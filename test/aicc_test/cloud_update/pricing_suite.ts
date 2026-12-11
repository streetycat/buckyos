import {
  AiccFailure,
  check,
  http,
  type Json,
  type Rpc,
  terminal,
  until,
} from "./core.ts";
import { instance, type SourceFile } from "./fixtures.ts";
import { creditMicro, PricingAccount } from "./pricing_account.ts";
import {
  PRICE_A,
  PRICE_B,
  PRICE_C,
  PRICE_CURRENCY,
  PRICE_DRIVER,
  PRICE_OTHER,
  PRICE_PROVIDER,
  PRICE_USAGE,
  pricingFiles,
  type PricingMutation,
  pricingRoot,
} from "./pricing_fixtures.ts";
import { buildT15TypedParams } from "../acceptance/run_t15_gateway.ts";
import { sourceDiff } from "./publisher.ts";

export type PricingCohort = "hot" | "disabled" | "uncreated";
type Context = {
  config: Json;
  runId: string;
  admin: Rpc;
  taskManager: Rpc;
  base: () => SourceFile[];
  publish: (files: SourceFile[], rejected?: boolean) => Promise<Json>;
  settings: (providers: Json[]) => Promise<void>;
  settle: () => Promise<Json>;
  provider: (profile: string, url: string, enabled?: boolean) => Json;
  track: (value: Json) => Promise<void>;
  quota: (
    profile: string,
    api: string,
    method: string,
    user: string,
  ) => Promise<void>;
};

export function assertPricingEvent(
  event: Json,
  price: number | null,
  credit: number,
): void {
  check(
    event.input_tokens === PRICE_USAGE.input_tokens &&
      event.output_tokens === 0,
    `Unexpected actual usage: ${JSON.stringify(event)}`,
  );
  check(
    creditMicro(event.credit) === BigInt(Math.round(credit * 1_000_000)) &&
      event.credit_status === (credit === 0 ? "free" : "charged"),
    `Wrong charged Credit/status: ${JSON.stringify(event)}`,
  );
  const finance = event.finance_snapshot_json;
  if (price === null) {
    check(finance == null, "Missing price was converted to a zero cost");
  } else {
    check(
      finance?.currency === PRICE_CURRENCY &&
        Math.abs(finance.amount - price) < 1e-10,
      `Wrong actual provider cost: ${JSON.stringify(finance)}`,
    );
    check(
      finance.pricing_source === "provider_basis" &&
        finance.pricing_basis?.value === price &&
        finance.pricing_basis?.model_driver === PRICE_DRIVER &&
        finance.pricing_basis?.currency === PRICE_CURRENCY,
      `Wrong pinned price provenance: ${JSON.stringify(finance)}`,
    );
  }
}

export class PricingSuite {
  readonly account: PricingAccount;
  private counter = 0;
  private root: string;
  private preflight?: Promise<void>;
  constructor(private context: Context) {
    this.root = pricingRoot(
      context.config.mock_url,
      context.config.pricing_mock_url,
    );
    this.account = new PricingAccount(
      context.admin,
      context.config,
      context.runId,
    );
  }
  files(phase: string, mode = "immediate"): SourceFile[] {
    return [...this.context.base(), ...pricingFiles(this.root, phase, mode)];
  }
  private async prepare(
    phase: string,
    cohort: PricingCohort = "hot",
    mode = "immediate",
  ): Promise<Json> {
    this.preflight ??= http(
      `${this.root}/mock/__mock/health`,
      {},
      this.context.config.timeout_ms ?? 30_000,
    )
      .then((health) =>
        check(
          health.pricing_usage?.input_tokens === PRICE_USAGE.input_tokens,
          "HTTPS endpoint is not the pricing-enabled Mock",
        )
      );
    await this.preflight;
    await this.context.settings([]);
    const published = await this.context.publish(this.files(phase, mode));
    await this.context.settings([
      this.context.provider(PRICE_OTHER, `${this.root}/mock/pricing/v1`),
      ...(cohort === "uncreated" ? [] : [
        this.context.provider(
          PRICE_PROVIDER,
          `${this.root}/mock/pricing/v1`,
          cohort !== "disabled",
        ),
      ]),
    ]);
    await this.context.settle();
    await this.account.initialize();
    return published;
  }
  private async evidence(task: string): Promise<Json> {
    return await until(`pricing usage ${task}`, async () => {
      const result = await this.context.admin.call("usage.query", {
        time_range: { kind: "last_1d" },
        filters: { task_ids: [task], user_ids: [this.account.userId] },
        output_mode: "events",
        zone_wide: true,
      });
      check(
        result.events.length <= 1,
        "A pricing call produced duplicate usage events",
      );
      return result.events[0];
    }, this.context.config.timeout_ms ?? 30_000);
  }
  async call(
    model: string,
    profile: string,
    price: number | null,
    options: {
      mode?: "stream" | "background";
      free?: boolean;
      credit?: number;
      skipBalance?: boolean;
      key?: string;
    } = {},
  ): Promise<Json> {
    const { config, taskManager } = this.context;
    const api = options.mode === "background" ? "vision.ocr" : "llm";
    const method = api === "llm" ? "chat.completions.create" : api;
    const exact = `${model}@${instance(profile)}`;
    const key = options.key ??
      `${this.context.runId}:pricing:${++this.counter}`;
    const params = buildT15TypedParams(
      api,
      exact,
      this.context.runId,
      options.mode === "stream" ? "stream" : "immediate",
      key,
    );
    params.idempotency_key = key;
    await this.context.quota(profile, api, method, this.account.userId);
    const balance = await this.account.balance();
    const count =
      (await http(`${config.mock_url}/mock/__mock/requests`)).requests.length;
    const response = await this.account.rpc.call(method, params);
    await this.context.track(response);
    const result = await terminal(
      { taskManager },
      response,
      config.timeout_ms ?? 30_000,
    );
    const task = response.task_id ?? result.task_id ?? result.id;
    check(typeof task === "string", "Pricing call has no task ID");
    const event = await this.evidence(task);
    const credit = options.free ? 0 : options.credit ?? (price ?? 0) * 100;
    assertPricingEvent(event, price, credit);
    check(
      event.provider_instance_name === instance(profile) &&
        event.user_id === this.account.userId && event.provider_model === exact,
      "Usage evidence belongs to another principal or model",
    );
    if (response.status === "succeeded") {
      check(
        response.cost?.currency === "CREDIT" &&
          Math.abs(response.cost.amount - credit) < 1e-10,
        `Public call cost differs from charged Credit: ${
          JSON.stringify(response.cost)
        }`,
      );
    }
    const after = await this.account.balance();
    if (!options.skipBalance) {
      check(
        balance - after === BigInt(Math.round(credit * 1_000_000)),
        `Balance delta does not match settled Credit: ${balance} -> ${after}`,
      );
    }
    const ledger = await this.context.admin.call("credit.ledger.list", {
      user_id: this.account.userId,
      limit: 100,
    });
    const charges = ledger.items.filter((item: Json) =>
      item.type === "charge" && item.task_id === task
    );
    check(
      charges.length === 1 &&
        creditMicro(charges[0].amount) ===
          BigInt(Math.round(credit * 1_000_000)) &&
        charges[0].status === event.credit_status,
      `Wrong ledger charge: ${JSON.stringify(charges)}`,
    );
    const mock = (await http(`${config.mock_url}/mock/__mock/requests`))
      .requests.slice(count);
    check(
      mock.some((r: Json) =>
        r.kind === "inference" && r.model === model &&
        r.usage?.input_tokens === PRICE_USAGE.input_tokens
      ),
      "Pricing call did not reach fixed-usage Mock",
    );
    return {
      request: { method, params },
      response,
      result,
      task,
      event,
      charges,
      mock,
      balance_before: String(balance),
      balance_after: String(after),
    };
  }
  private async reject(
    model = PRICE_A,
    profile = PRICE_PROVIDER,
    unpriced = true,
  ): Promise<Json> {
    await this.context.quota(
      profile,
      "llm",
      "chat.completions.create",
      this.account.userId,
    );
    const before = await this.account.balance();
    const offset =
      (await http(`${this.context.config.mock_url}/mock/__mock/requests`))
        .requests.length;
    let rejection: AiccFailure | undefined;
    try {
      const response = await this.account.rpc.call("chat.completions.create", {
        exact_model: `${model}@${instance(profile)}`,
        messages: [{
          role: "user",
          content: [{ type: "text", text: "fixed pricing probe" }],
        }],
        idempotency_key: `${this.context.runId}:pricing:reject:${++this
          .counter}`,
      });
      await this.context.track(response);
      await terminal(
        { taskManager: this.context.taskManager },
        response,
        this.context.config.timeout_ms ?? 30_000,
      );
    } catch (error) {
      check(error instanceof AiccFailure, `Not an AICC rejection: ${error}`);
      rejection = error;
    }
    const data = rejection?.detail.data ?? rejection?.detail;
    check(
      rejection && (unpriced
        ? rejection.code === "resource_not_permitted" &&
          data?.details?.reason === "unpriced"
        : [
          "no_provider_available",
          "no_candidate_model",
          "resource_not_permitted",
        ].includes(rejection.code ?? "")),
      `Wrong missing-price/inactive rejection: ${rejection}`,
    );
    check(
      await this.account.balance() === before,
      "Rejected call changed balance",
    );
    const audit =
      (await http(`${this.context.config.mock_url}/mock/__mock/requests`))
        .requests.slice(offset);
    check(
      !audit.some((r: Json) => r.kind === "inference"),
      "Rejected pricing call reached upstream",
    );
    return { code: rejection.code, detail: rejection.detail, mock: audit };
  }
  private async target(
    model: string,
    profile: string,
    price: number | null,
  ): Promise<Json> {
    if (price !== null) return await this.call(model, profile, price);
    const rejected = await this.reject(model, profile);
    await this.account.coefficient(0);
    try {
      return {
        rejected,
        free: await this.call(model, profile, null, { free: true }),
      };
    } finally {
      await this.account.coefficient(1);
    }
  }
  async mutation(
    change: PricingMutation,
    cohort: PricingCohort,
    evidence: Json,
  ): Promise<void> {
    evidence.before_publish = await this.prepare(change.before, cohort);
    if (cohort === "hot") {
      evidence.before = await this.target(
        PRICE_A,
        PRICE_PROVIDER,
        ["no-file", "no-entry"].includes(change.before) ? null : .01,
      );
    } else {evidence.inactive_before = await this.reject(
        PRICE_A,
        PRICE_PROVIDER,
        false,
      );}
    evidence.diff = sourceDiff(
      this.files(change.before),
      this.files(change.after),
    );
    evidence.published = await this.context.publish(
      this.files(change.after),
      change.rejected,
    );
    await this.context.settle();
    if (cohort !== "hot") {
      evidence.inactive_after = await this.reject(
        PRICE_A,
        PRICE_PROVIDER,
        false,
      );
      if (cohort === "uncreated") {
        const draft = this.context.provider(
          PRICE_PROVIDER,
          `${this.root}/mock/pricing/v1`,
        );
        delete draft.enabled;
        evidence.activation = await this.context.admin.call(
          "provider.add",
          draft,
        );
      } else {
        const list = await this.context.admin.call("provider.list", {});
        evidence.activation = await this.context.admin.call("provider.update", {
          provider_instance_name: instance(PRICE_PROVIDER),
          settings_revision: list.settings_revision,
          enabled: true,
        });
      }
      await this.context.settle();
    }
    const errors: string[] = [];
    try {
      evidence.after = await this.target(PRICE_A, PRICE_PROVIDER, change.price);
    } catch (e) {
      errors.push(String(e));
      evidence.hot_defect = String(e);
    }
    const sibling = change.rejected ? .03 : change.sibling;
    evidence.same_file_control = await this.target(
      PRICE_B,
      PRICE_PROVIDER,
      sibling,
    );
    evidence.other_file_control = await this.call(PRICE_C, PRICE_OTHER, .04);
    await this.context.admin.call("service.reload_settings", {});
    await this.context.settle();
    evidence.rebuilt = await this.target(PRICE_A, PRICE_PROVIDER, change.price);
    await this.context.publish(this.files("v1"));
    await this.context.settle();
    evidence.restored = await this.call(PRICE_A, PRICE_PROVIDER, .01);
    const key = `${this.context.runId}:pricing:replay:${++this.counter}`;
    const first = await this.call(PRICE_A, PRICE_PROVIDER, .01, { key });
    const balance = await this.account.balance();
    const replay = await this.account.rpc.call(
      "chat.completions.create",
      first.request.params,
    );
    check(
      replay.task_id === first.task && await this.account.balance() === balance,
      "Idempotent pricing replay billed twice",
    );
    evidence.replay = replay;
    check(!errors.length, errors.join("; "));
  }
  async override(evidence: Json): Promise<void> {
    evidence.before_publish = await this.prepare("v1");
    await this.account.override(true);
    try {
      evidence.v1 = await this.call(PRICE_A, PRICE_PROVIDER, .01, {
        credit: 3,
      });
      evidence.published = await this.context.publish(this.files("entry-v2"));
      await this.context.settle();
      evidence.v2 = await this.call(PRICE_A, PRICE_PROVIDER, .02, {
        credit: 3,
      });
      evidence.deleted_publish = await this.context.publish(
        this.files("no-entry"),
      );
      await this.context.settle();
      evidence.deleted = await this.call(PRICE_A, PRICE_PROVIDER, null, {
        credit: 3,
      });
    } finally {
      await this.account.override(false);
    }
    evidence.no_price = await this.reject();
    await this.context.publish(this.files("v1"));
    await this.context.settle();
    evidence.fallback = await this.call(PRICE_A, PRICE_PROVIDER, .01);
  }
  async inflight(mode: "stream" | "background", evidence: Json): Promise<void> {
    evidence.before_publish = await this.prepare("v1", "hot", mode);
    const gate = `${this.context.config.mock_url}/mock/__mock/gate`;
    await http(gate, {
      method: "POST",
      body: JSON.stringify({
        cell: "pricing",
        kind: mode === "stream" ? "stream" : "poll",
      }),
    });
    const pending = this.call(PRICE_A, PRICE_PROVIDER, .01, {
      mode,
      skipBalance: true,
    })
      .then((result) => ({ result }), (error) => ({ error }));
    let beforeRelease = 0n;
    let updateError: unknown;
    try {
      evidence.gate = await until("pricing call pinned", async () => {
        const state = await http(gate);
        return state.blocked ? state : undefined;
      }, this.context.config.timeout_ms ?? 30_000);
      evidence.published = await this.context.publish(
        this.files("entry-v2", mode),
      );
      await this.context.settle();
      evidence.new_call = await this.call(PRICE_A, PRICE_PROVIDER, .02);
      evidence.deleted_publish = await this.context.publish(
        this.files("no-entry", mode),
      );
      await this.context.settle();
      evidence.new_after_delete = await this.reject();
      beforeRelease = await this.account.balance();
    } catch (error) {
      updateError = error;
    } finally {
      await http(gate, { method: "POST", body: "{}" });
    }
    const completed = await pending;
    if (updateError) throw updateError;
    if ("error" in completed) throw completed.error;
    evidence.old_call = completed.result;
    check(
      beforeRelease - await this.account.balance() === 1_000_000n,
      "Inflight request did not retain its original Credit price",
    );
    await this.context.publish(this.files("v1", mode));
    await this.context.settle();
    evidence.restored = await this.call(PRICE_A, PRICE_PROVIDER, .01);
  }
}
