import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { catalog, type Cell, cells, coverage, REPO } from "./catalog.ts";
import {
  A,
  B,
  baseline,
  cellFiles,
  cellProfile,
  EXTRA,
  instance,
  lifecycleFiles,
  MAIN,
  type Mutation,
  NS,
  OTHER,
  probeFiles,
  providerFiles,
  PUBLIC_MODEL,
  type SourceFile,
  UPSTREAM_MODEL,
  VARIANT,
} from "./fixtures.ts";
import {
  assertMissingProfile,
  assertUnavailable,
  check,
  digest,
  http,
  type Json,
  readJson,
  reports,
  type Result,
  save,
  session,
  terminal,
  until,
} from "./core.ts";
import { Publisher, sourceDiff } from "./publisher.ts";
import {
  assertT15ResponseMapping,
  buildT15TypedParams,
} from "../acceptance/run_t15_gateway.ts";

import { selectCases } from "./selection.ts";
import { PricingSuite } from "./pricing_suite.ts";
import { restorePricingAccount } from "./pricing_account.ts";

export type RunOptions = {
  suite: "smoke" | "full";
  case?: string;
  adapter?: string;
};
export class Runner {
  results: Result[] = [];
  runId = `cloud-${new Date().toISOString().replace(/\D/g, "")}-${process.pid}`;
  dir: string;
  private base: SourceFile[] = [];
  private current: SourceFile[] = [];
  private client!: Awaited<ReturnType<typeof session>>;
  private original!: string;
  private settings!: Json;
  private counter = 0;
  private tasks = new Set<string>();
  private quotaKeys = new Set<string>();
  private publisher: Publisher;
  private pricing?: PricingSuite;
  constructor(readonly config: Json) {
    this.dir = join(config.report_dir, this.runId);
    this.publisher = new Publisher({
      ...config.publisher,
      state_dir: config.state_dir,
    });
  }
  async initialize(): Promise<void> {
    this.client = await session(this.config);
    this.base = await baseline(this.config.mock_url);
    this.current = this.base;
    await http(`${this.config.mock_url}/mock/__mock/health`);
    await mkdir(this.config.state_dir, { recursive: true, mode: 0o700 });
    const journal = join(this.config.state_dir, "settings-original.json");
    const existing = await readFile(journal, "utf8").catch((e) => {
      if (e.code === "ENOENT") return undefined;
      throw e;
    });
    check(
      !existing,
      "Interrupted settings transaction exists; run reset before a new run",
    );
    for (
      const name of ["tasks.json", "quota-keys.json", "pricing-recovery.json"]
    ) {
      const remaining = await readFile(
        join(this.config.state_dir, name),
        "utf8",
      ).catch((e) => {
        if (e.code === "ENOENT") return undefined;
        throw e;
      });
      check(
        !remaining,
        `${name} recovery journal exists; run reset before a new run`,
      );
    }
    const raw = await this.client.systemConfig.call("sys_config_get", {
      key: "services/aicc/settings",
    });
    check(typeof raw.value === "string", "sys_config_get returned no settings");
    this.original = raw.value;
    this.settings = JSON.parse(raw.value);
    // This is a recovery journal, not report evidence. It must preserve secrets
    // verbatim and remain private; reports always redact credentials.
    await writeFile(journal, this.original, { mode: 0o600, flag: "wx" });
  }
  private async settingsWith(providers: Json[]): Promise<void> {
    const value = JSON.stringify({ ...this.settings, providers });
    await this.client.systemConfig.call("sys_config_set", {
      key: "services/aicc/settings",
      value,
    });
    await until("settings visibility", async () => {
      const raw = await this.client.systemConfig.call("sys_config_get", {
        key: "services/aicc/settings",
      });
      return raw.value === value ? true : undefined;
    });
    await this.client.aicc.call("service.reload_settings", {});
  }
  private provider(profile: string, baseUrl: string, enabled = true): Json {
    return {
      provider_instance_name: instance(profile),
      provider_type: "cloud_api",
      provider_profile_id: profile,
      base_url: baseUrl,
      credentials: { api_token: { inline_secret: "mock-cloud-key" } },
      enabled,
      auto_sync_models: false,
      timeout_ms: this.config.timeout_ms ?? 30_000,
    };
  }
  private async track(value: Json): Promise<void> {
    if (typeof value.task_id === "string") {
      this.tasks.add(value.task_id);
      await save(join(this.config.state_dir, "tasks.json"), [...this.tasks]);
    }
  }
  private async quota(
    profile: string,
    api: string,
    method: string,
    user = this.client.userId,
  ): Promise<void> {
    check(user, "username/user ID is required for isolated Mock quota truth");
    const key = [
      "services/aicc/quota",
      user,
      user,
      user === this.client.userId
        ? this.config.app_id ?? "control-panel"
        : "system:aicc",
      api.split(".")[0],
      method,
      instance(profile),
    ].join("/");
    if (this.quotaKeys.has(key)) return;
    this.quotaKeys.add(key);
    await save(join(this.config.state_dir, "quota-keys.json"), [
      ...this.quotaKeys,
    ]);
    const now = Date.now();
    await this.client.systemConfig.call("sys_config_set", {
      key,
      value: JSON.stringify({
        period_start_ms: now - 60_000,
        period_end_ms: now + 86_400_000,
        max_request_units: 1_000_000,
        max_cost: null,
        reset_at: new Date(now + 86_400_000).toISOString(),
      }),
    });
  }
  private probes(main: "enabled" | "disabled" | "absent"): Json[] {
    const url = `${this.config.mock_url}/mock/probe/v1/v1`;
    return [
      this.provider(OTHER, url),
      this.provider(EXTRA, url),
      ...(main === "absent"
        ? []
        : [this.provider(MAIN, url, main === "enabled")]),
    ];
  }
  async publish(files: SourceFile[], rejected = false): Promise<Json> {
    const before = await this.client.aicc.call("metadata_feed.status", {});
    const published = await this.publisher.publish(files);
    const checked = await this.client.aicc.call("metadata_feed.check_now", {});
    const outcomes = checked.report?.sources?.filter((s: Json) =>
      s.url.replace(/\/$/, "") === this.config.source_url.replace(/\/$/, "")
    );
    check(
      outcomes?.length,
      "Configured cloud source is absent from client check report",
    );
    check(
      outcomes.some((s: Json) =>
        rejected
          ? s.outcome?.result === "merge_rejected" ||
            s.outcome?.outcome === "merge_rejected" ||
            s.outcome?.type === "merge_rejected"
          : ["accepted", "unchanged"].includes(
            s.outcome?.result ?? s.outcome?.outcome ?? s.outcome?.type,
          )
      ),
      `Unexpected source outcome: ${JSON.stringify(outcomes)}`,
    );
    const items = await this.client.aicc.call("metadata_items.list", {});
    if (rejected) {
      check(
        items.generation === before.generation,
        "Rejected snapshot changed effective generation",
      );
    } else {
      for (const f of files.filter((f) => f.id.startsWith(NS))) {
        const claim = published.claims.items.find((x: Json) =>
          x.id === f.id && x.kind === f.kind
        );
        check(
          claim &&
            items.items.some((x: Json) =>
              x.id === f.id && x.kind === f.kind && x.obj_id === claim.obj_id &&
              x.origin?.type === "publisher" &&
              x.origin.did === published.publisher
            ),
          `${f.kind}/${f.id} differs from the signed cloud version (override/other publisher?)`,
        );
      }
      for (
        const f of this.current.filter((f) =>
          f.id.startsWith(NS) &&
          !files.some((n) => n.kind === f.kind && n.id === f.id)
        )
      ) {
        check(
          !items.items.some((x: Json) => x.kind === f.kind && x.id === f.id),
          `${f.kind}/${f.id} survived deletion`,
        );
      }
      this.current = files;
    }
    return { published, checked, items };
  }
  private phase(name: string): SourceFile[] {
    return [
      ...this.base.filter((f) => !f.id.startsWith(NS)),
      ...probeFiles(this.config.mock_url, name),
    ];
  }
  private async settle(requireApplied = true): Promise<Json> {
    let stable: string | undefined;
    return await until("runtime metadata convergence", async () => {
      const status = await this.client.aicc.call("metadata_feed.status", {});
      const catalog = await this.client.aicc.call("provider.catalog", {});
      const key = JSON.stringify(status.providers);
      const matched = !requireApplied ||
        status.providers.every((p: Json) =>
          !p.routable || p.metadata_applied_seq === status.generation
        );
      if (
        matched && catalog.generation === status.generation && key === stable
      ) return status;
      stable = key;
      return undefined;
    }, this.config.timeout_ms ?? 30_000);
  }
  private async probe(
    model: string,
    profile: string,
    works: boolean,
    version = 1,
  ): Promise<Json> {
    const before = await http(`${this.config.mock_url}/mock/__mock/requests`);
    const llm = model.startsWith(VARIANT);
    await this.quota(
      profile,
      llm ? "llm" : "embedding.text",
      llm ? "chat.completions.create" : "embedding.text",
    );
    let result: any, error: string | undefined, rejection: Json | undefined;
    try {
      result = await this.client.aicc.call(
        llm ? "chat.completions.create" : "embedding.text",
        {
          exact_model: `${model}@${instance(profile)}`,
          ...(llm
            ? {
              messages: [{
                role: "user",
                content: [{ type: "text", text: "unchanged cloud probe" }],
              }],
              max_output_tokens: 32,
            }
            : {
              items: [{ type: "text", id: "a", text: "unchanged cloud probe" }],
            }),
          idempotency_key: `${this.runId}:${++this.counter}`,
        },
      );
      await this.track(result);
      result = await terminal(
        this.client,
        result,
        this.config.timeout_ms ?? 30_000,
      );
    } catch (e) {
      if (!works) rejection = assertUnavailable(e);
      error = String(e);
    }
    const after = await http(`${this.config.mock_url}/mock/__mock/requests`);
    const requests = after.requests.slice(before.requests.length).filter((
      r: Json,
    ) => r.kind === "inference");
    check(
      works ? !error : !!error,
      `Expected ${works ? "success" : "failure"}, observed ${
        error ?? JSON.stringify(result)
      }`,
    );
    if (works) {
      check(
        requests.length === 1 && requests[0].version === version,
        `Wrong upstream request/version: ${JSON.stringify(requests)}`,
      );
      const findVector = (v: any): number[] | undefined => {
        if (!v || typeof v !== "object") return undefined;
        if (Array.isArray(v.embedding) && typeof v.embedding[0] === "number") {
          return v.embedding;
        }
        for (const x of Object.values(v)) {
          const found = findVector(x);
          if (found) return found;
        }
      };
      check(
        model.startsWith(VARIANT)
          ? JSON.stringify(result).includes(`cloud-v${version}`)
          : findVector(result)?.[0] === version,
        "Client result does not reflect metadata version",
      );
    } else {check(
        requests.length === 0,
        `Unavailable model unexpectedly reached upstream: ${
          JSON.stringify(requests)
        }`,
      );}
    return {
      model,
      profile,
      works,
      version,
      result,
      error,
      rejection,
      requests,
    };
  }
  private async record(
    id: string,
    fn: (evidence: Json) => Promise<void> | void,
  ): Promise<void> {
    const started = Date.now();
    const evidence: Json = {};
    const row: Result = { id, status: "not_run", elapsed_ms: 0 };
    this.results.push(row);
    try {
      await fn(evidence);
      row.status = "passed";
    } catch (error) {
      row.status = "failed";
      row.error = String(error);
    } finally {
      evidence.final_feed_status = await this.client.aicc.call(
        "metadata_feed.status",
        {},
      ).catch((e) => ({ error: String(e) }));
      evidence.mock_requests = await http(
        `${this.config.mock_url}/mock/__mock/requests`,
      ).catch((e) => ({ error: String(e) }));
      if (id.startsWith("protocol.") && !evidence.mock) {
        evidence.mock = await http(
          `${this.config.mock_url}/mock/cell/${
            encodeURIComponent(id.slice(9))
          }/__mock/requests`,
        ).catch((e) => ({ error: String(e) }));
      }
      row.elapsed_ms = Date.now() - started;
      const dir = join(this.dir, "cases", id);
      await save(join(dir, "evidence.json"), { ...row, ...evidence });
      await save(
        join(dir, "published-diff.json"),
        evidence.diff ?? evidence.published ?? {},
      );
      await save(join(dir, "feed-status.json"), evidence.final_feed_status);
      await save(
        join(dir, "client-result.json"),
        evidence.result ??
          {
            before: evidence.before_call ?? evidence.before,
            after: evidence.after_call ?? evidence.after_enable ??
              evidence.after ?? evidence.new_call,
            rebuilt: evidence.rebuilt,
            restored: evidence.restored,
          },
      );
      await save(
        join(dir, "mock-requests.json"),
        evidence.mock ?? evidence.mock_requests,
      );
      await save(join(dir, "artifact-digests.json"), evidence.artifacts ?? []);
      await reports(this.dir, this.results, { run_id: this.runId });
      console.log(`${row.status}: ${id}${row.error ? `: ${row.error}` : ""}`);
    }
  }
  private async mutation(
    m: Mutation,
    cohort: "hot" | "disabled" | "uncreated",
  ): Promise<void> {
    await this.record(`${m.id}.${cohort}`, async (evidence) => {
      evidence.definition = m;
      evidence.cohort = cohort;
      const target = (works: boolean, version = 1) =>
        this.probe(
          m.probe === "variant" ? `${VARIANT}:reasoning-low` : A,
          MAIN,
          works,
          version,
        );
      await this.settingsWith([]);
      await this.publish(this.phase("baseline"));
      if (cohort === "hot") await this.settingsWith(this.probes("enabled"));
      // Establish the initial accepted state even for deliberately invalid
      // deletions; a rejected candidate must retain this exact state.
      const before = this.phase(m.before), after = this.phase(m.after);
      evidence.before_publish = await this.publish(before);
      if (cohort !== "hot") {
        await this.settingsWith(
          this.probes(cohort === "disabled" ? "disabled" : "absent"),
        );
      }
      await this.settle(false);
      const initiallyAvailable =
        (cohort === "hot" && m.kind === "known_provider" &&
          m.operation === "add") || ![
          "no-driver",
          "no-model",
          "no-rules",
          "no-rule",
          "no-known",
          "no-profile",
          "mapping-none",
          "variant-none",
        ].includes(m.before);
      evidence.before_call = await target(
        cohort === "hot" && initiallyAvailable,
        m.beforeVersion ?? (m.before === "exact-over-pattern" ? 2 : 1),
      );
      evidence.diff = sourceDiff(before, after);
      evidence.update = await this.publish(after, m.rejected);
      evidence.runtime = await this.settle(
        m.after !== "no-rules" && m.after !== "no-all",
      );
      // Finish every hot assertion before any settings operation can rebuild
      // runtimes. A failed desired hot behavior remains a product failure.
      const hotErrors: string[] = [];
      if (cohort === "hot") {
        try {
          evidence.after_call = await target(
            m.targetWorks,
            m.version === "v2" ? 2 : 1,
          );
          if (m.wirePath) {
            check(
              evidence.after_call.requests[0]?.path === m.wirePath,
              `Wrong hot client endpoint: ${
                JSON.stringify(evidence.after_call.requests)
              }`,
            );
          }
        } catch (e) {
          hotErrors.push(String(e));
          evidence.hot_defect = String(e);
        }
      } else {
        evidence.before_enable = await target(false);
        try {
          if (cohort === "uncreated") {
            const draft = this.provider(
              MAIN,
              `${this.config.mock_url}/mock/probe/v1/v1`,
            );
            delete draft.enabled;
            evidence.activation = await this.client.aicc.call(
              "provider.add",
              draft,
            );
          } else {
            const list = await this.client.aicc.call("provider.list", {});
            evidence.activation = await this.client.aicc.call(
              "provider.update",
              {
                provider_instance_name: instance(MAIN),
                settings_revision: list.settings_revision,
                enabled: true,
              },
            );
          }
        } catch (e) {
          evidence.activation_error = String(e);
          check(
            !m.targetWorks,
            `Expected provider activation to succeed: ${e}`,
          );
          evidence.activation_rejection = assertMissingProfile(e, MAIN);
        }
        await this.settle(false);
        evidence.after_enable = await target(
          m.targetWorks,
          m.version === "v2" ? 2 : 1,
        );
        if (m.wirePath) {
          check(
            evidence.after_enable.requests[0]?.path === m.wirePath,
            `Wrong activated client endpoint: ${
              JSON.stringify(evidence.after_enable.requests)
            }`,
          );
        }
      }
      const controlModel = m.scope === "entry" && m.kind !== "known_provider"
        ? B
        : `${NS}-control`;
      const controlProfile = controlModel === B ? MAIN : OTHER;
      evidence.control = await this.probe(controlModel, controlProfile, true);
      if (m.probe === "variant") {
        evidence.same_file_variant_control = await this.probe(
          `${VARIANT}:reasoning-high`,
          MAIN,
          true,
          2,
        );
      }
      if (m.scope === "entry" && m.kind === "known_provider") {
        evidence.same_file_control = await this.probe(B, EXTRA, true);
      }
      await this.client.aicc.call("service.reload_settings", {});
      await this.settle(false);
      evidence.rebuilt = await target(
        m.targetWorks,
        m.version === "v2" ? 2 : 1,
      );
      if (m.wirePath) {
        check(
          evidence.rebuilt.requests[0]?.path === m.wirePath,
          `Wrong rebuilt client endpoint: ${
            JSON.stringify(evidence.rebuilt.requests)
          }`,
        );
      }
      evidence.restored_publish = await this.publish(
        this.phase(m.probe === "variant" ? "variant-v1" : "baseline"),
      );
      await this.settingsWith(this.probes("enabled"));
      await this.settle();
      evidence.restored = await target(true);
      const unchanged = await this.client.aicc.call(
        "metadata_feed.check_now",
        {},
      );
      check(
        unchanged.report.generation ===
          evidence.restored_publish.items.generation,
        "Repeated check unexpectedly changed generation",
      );
      evidence.idempotent_check = unchanged;
      check(!hotErrors.length, hotErrors.join("; "));
    });
  }
  private async artifacts(value: any, cell: Cell): Promise<Json[]> {
    const resources: Json[] = [];
    const visit = (v: any) => {
      if (!v || typeof v !== "object") return;
      if (typeof v.data_base64 === "string") {
        resources.push({ base64: v.data_base64 });
      } else if (
        typeof v.url === "string" && ["url", "named_object"].includes(v.kind)
      ) resources.push({ url: v.url });
      else if (typeof v.obj_id === "string" && v.kind === "named_object") {
        resources.push({ obj_id: v.obj_id });
      }
      for (const child of Object.values(v)) visit(child);
    };
    visit(value);
    const expected = new Set<string>();
    for (
      const name of ["transparent.png", "marker.jpg", "speech_8khz_stereo.wav"]
    ) {
      expected.add(
        digest(await readFile(join(REPO, "test/aicc_test/fixtures", name))),
      );
    }
    expected.add(
      digest(
        await readFile(join(REPO, "test/aicc_test/cloud_update/video.mp4")),
      ),
    );
    const inline = (v: any) => {
      if (!v || typeof v !== "object") return;
      for (const [key, child] of Object.entries(v)) {
        if (
          ["data_base64", "b64_json", "data", "result", "audio"].includes(
            key,
          ) && typeof child === "string" && /^[A-Za-z0-9+/]+={0,2}$/.test(child)
        ) {
          expected.add(digest(Buffer.from(child, "base64")));
          if (key === "audio" && /^(?:[a-fA-F0-9]{2})+$/.test(child)) {
            expected.add(digest(Buffer.from(child, "hex")));
          }
        }
        inline(child);
      }
    };
    inline(cell.contract.success_fixture);
    inline(cell.contract.async_result_fixture);
    inline(cell.contract.inline_artifact_success_fixture);
    if (cell.contract.success_fixture_base64) {
      expected.add(
        digest(Buffer.from(cell.contract.success_fixture_base64, "base64")),
      );
    }
    const out: Json[] = [];
    for (const r of resources) {
      const response = r.base64
        ? undefined
        : await fetch(`${this.config.gateway_url}/kapi/aicc/artifact/open`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${this.client.token}`,
            "content-type": "application/json",
          },
          body: JSON.stringify(
            r.obj_id ? { obj_id: r.obj_id } : { url: r.url },
          ),
          signal: AbortSignal.timeout(this.config.timeout_ms ?? 30_000),
          redirect: "error",
        });
      check(
        !response || response.ok,
        `Artifact open failed: ${response?.status}`,
      );
      const bytes = r.base64
        ? Buffer.from(r.base64, "base64")
        : Buffer.from(await response!.arrayBuffer());
      const hash = digest(bytes);
      check(
        bytes.length > 0 && expected.has(hash),
        "Artifact bytes differ from the fixed Mock fixtures",
      );
      out.push({
        url: r.url,
        obj_id: r.obj_id,
        bytes: bytes.length,
        sha256: hash,
      });
    }
    if (/^(image\.|video\.|audio\.(tts|music|enhance))/.test(cell.api)) {
      check(out.length > 0, "Media call produced no readable artifact");
    }
    return out;
  }
  private async cellParams(cell: Cell, profile: string): Promise<Json> {
    const native = cell.driver === "aicc" || cell.api === "audio.caption"
      ? await readJson(
        join(
          REPO,
          `src/frame/aicc/src/protocol/testdata/aicc_contract/v1/requests/${cell.method}.json`,
        ),
      )
      : undefined;
    const params = native
      ? {
        ...native.params,
        exact_model: `${cell.model}@${instance(profile)}`,
      }
      : {
        ...buildT15TypedParams(
          cell.api,
          `${cell.model}@${instance(profile)}`,
          this.runId,
          cell.mode as any,
          cell.id,
        ),
        ...(cell.contract.canonical_request_overrides ?? {}),
      };
    params.idempotency_key = `${this.runId}:${++this.counter}`;
    params.execution_mode = cell.mode === "stream" ? "stream" : "immediate";
    delete params.aicc_contract_version;
    return params;
  }
  private async exercise(
    cell: Cell,
    profile = cellProfile(cell),
    real = false,
  ): Promise<Json> {
    await http(`${this.config.mock_url}/mock/__mock/select`, {
      method: "POST",
      body: JSON.stringify(
        real ? { profile: cell.profile } : { cell: cell.id },
      ),
    });
    await this.quota(profile, cell.api, cell.method);
    const before =
      (await http(`${this.config.mock_url}/mock/__mock/requests`)).requests
        .length;
    const params = await this.cellParams(cell, profile);
    const route = await this.client.aicc.call("route.resolve", {
      api_type: cell.api,
      logical_model: params.exact_model,
      execution_mode: cell.mode === "stream" ? "stream" : "immediate",
    });
    check(
      route.protocol_adapter_id === cell.adapter &&
        route.operation === cell.operation,
      `Unexpected binding: ${JSON.stringify(route)}`,
    );
    const submitted = await this.client.aicc.call(cell.method, params);
    await this.track(submitted);
    const result = await terminal(
      this.client,
      submitted,
      this.config.timeout_ms ?? 30_000,
    );
    if (cell.driver !== "aicc") {
      assertT15ResponseMapping(cell.api, result, cell.contract);
    }
    const artifacts = await this.artifacts(result, cell);
    const audit = (await http(`${this.config.mock_url}/mock/__mock/requests`))
      .requests.slice(before);
    check(
      audit.some((r: Json) =>
        r.kind === "inference" &&
        (real ? r.provider === cell.profile : r.cell === cell.id)
      ),
      "No matching upstream inference",
    );
    let wire: Json[] = audit;
    if (!real && cell.driver !== "aicc") {
      wire = (await http(
        `${this.config.mock_url}/mock/cell/${
          encodeURIComponent(cell.id)
        }/__mock/requests`,
      )).requests;
      check(
        wire.length > 0 && wire.every((r) => !r.validation_errors?.length),
        `Wire validation failed: ${JSON.stringify(wire)}`,
      );
      if (cell.mode === "background" && cell.contract.async_protocol) {
        check(
          wire.some((r) =>
            r.async_step === "poll" || r.async_step === "result"
          ),
          "Async case did not exercise task polling/result",
        );
      }
    }
    return {
      route,
      request: { method: cell.method, params },
      result,
      artifacts,
      mock: { requests: wire },
      audit,
      coverage: {
        adapter: cell.adapter,
        operation: cell.operation,
        api: cell.api,
        mode: cell.mode,
        profile: cell.profile,
      },
    };
  }
  private async unavailableCell(
    cell: Cell,
    profile = cellProfile(cell),
  ): Promise<Json> {
    await this.quota(profile, cell.api, cell.method);
    const before =
      (await http(`${this.config.mock_url}/mock/__mock/requests`)).requests
        .length;
    let failure: unknown;
    try {
      const result = await this.client.aicc.call(
        cell.method,
        await this.cellParams(cell, profile),
      );
      await this.track(result);
      await terminal(this.client, result, this.config.timeout_ms ?? 30_000);
    } catch (error) {
      failure = error;
    }
    const rejection = assertUnavailable(failure);
    const requests =
      (await http(`${this.config.mock_url}/mock/__mock/requests`)).requests
        .slice(before);
    check(
      !requests.some((r: Json) => r.kind === "inference"),
      "Unavailable model reached upstream",
    );
    return { rejection, requests };
  }
  private async protocol(cell: Cell): Promise<void> {
    await this.record(`protocol.${cell.id}`, async (evidence) => {
      await this.settingsWith([]);
      evidence.published = await this.publish([
        ...this.base,
        ...cellFiles(cell, this.config.mock_url),
      ]);
      const profile = cellProfile(cell);
      await this.settingsWith([
        this.provider(
          profile,
          `${this.config.mock_url}/mock/cell/${
            encodeURIComponent(cell.id)
          }${cell.endpoint}`,
        ),
      ]);
      await this.settle();
      await http(`${this.config.mock_url}/mock/__mock/reset`, {
        method: "POST",
      });
      Object.assign(evidence, await this.exercise(cell));
    });
  }
  private async lifecycle(cell: Cell): Promise<void> {
    await this.record(`lifecycle.${cell.adapter}`, async (evidence) => {
      const files = (
        phase: "absent" | "v1" | "excluded",
      ) => [...this.base, ...lifecycleFiles(cell, this.config.mock_url, phase)];
      await this.settingsWith([]);
      await this.publish(files("absent"));
      await this.settingsWith([
        this.provider(
          cellProfile(cell),
          `${this.config.mock_url}/mock/cell/${
            encodeURIComponent(cell.id)
          }${cell.endpoint}`,
        ),
      ]);
      await this.settle();
      const control = { ...cell, model: `${cell.model}-control` };
      evidence.absent = await this.unavailableCell(cell);
      evidence.control_before = await this.exercise(control);
      evidence.add = await this.publish(files("v1"));
      await this.settle();
      evidence.v1 = await this.exercise(cell);
      evidence.update = await this.publish(files("excluded"));
      await this.settle();
      evidence.excluded = await this.unavailableCell(cell);
      evidence.control_updated = await this.exercise(control);
      evidence.delete = await this.publish(files("absent"));
      await this.settle();
      evidence.deleted = await this.unavailableCell(cell);
      evidence.control_deleted = await this.exercise(control);
      evidence.restore = await this.publish(files("v1"));
      await this.settle();
      evidence.restored = await this.exercise(cell);
    });
  }
  private async realProvider(cell: Cell): Promise<void> {
    await this.record(
      `provider.${cell.profile}.${cell.adapter}.${cell.api}`,
      async (evidence) => {
        await this.settingsWith([]);
        const files = providerFiles(this.base, cell);
        evidence.published = await this.publish([...this.base, ...files]);
        const known = files[0].document.providers[0];
        await this.settingsWith([
          this.provider(cellProfile(cell), known.base_url),
        ]);
        await this.settle();
        Object.assign(
          evidence,
          await this.exercise(cell, cellProfile(cell), true),
        );
        evidence.known_provider = known;
      },
    );
  }
  private async inflight(cell: Cell): Promise<void> {
    await this.record(`inflight.${cell.mode}`, async (evidence) => {
      const files = (
        phase: "v1" | "excluded" | "absent",
      ) => [...this.base, ...lifecycleFiles(cell, this.config.mock_url, phase)];
      await this.settingsWith([]);
      await this.publish(files("v1"));
      await this.settingsWith([
        this.provider(
          cellProfile(cell),
          `${this.config.mock_url}/mock/cell/${
            encodeURIComponent(cell.id)
          }${cell.endpoint}`,
        ),
      ]);
      await this.settle();
      await this.quota(cellProfile(cell), cell.api, cell.method);
      const gate = `${this.config.mock_url}/mock/__mock/gate`;
      await http(gate, {
        method: "POST",
        body: JSON.stringify({
          cell: cell.id,
          kind: cell.mode === "stream" ? "stream" : "poll",
        }),
      });
      const pending = this.client.aicc.call(
        cell.method,
        await this.cellParams(cell, cellProfile(cell)),
      ).then(async (result) => {
        await this.track(result);
        return await terminal(
          this.client,
          result,
          this.config.timeout_ms ?? 30_000,
        );
      });
      const observed = pending.then(
        (result) => ({ result }),
        (error) => ({ error }),
      );
      try {
        evidence.gate = await until("inflight request paused", async () => {
          const state = await http(gate);
          return state.blocked ? state : undefined;
        }, this.config.timeout_ms ?? 30_000);
        evidence.update = await this.publish(files("excluded"));
        await this.settle();
        evidence.new_call = await this.unavailableCell(cell);
        evidence.delete = await this.publish(files("absent"));
        await this.settle();
        evidence.new_call_after_delete = await this.unavailableCell(cell);
      } finally {
        await http(gate, { method: "POST", body: "{}" });
      }
      const completed = await observed;
      if ("error" in completed) throw completed.error;
      evidence.control = await this.exercise({
        ...cell,
        mode: "immediate",
        model: `${cell.model}-control`,
      });
      evidence.old_call = completed.result;
      assertT15ResponseMapping(cell.api, completed.result, cell.contract);
      evidence.artifacts = await this.artifacts(completed.result, cell);
      await this.publish(files("v1"));
      await this.settle();
      evidence.restored = await this.exercise(cell);
    });
  }
  private async identity(): Promise<void> {
    await this.record("identity.upstream-model", async (evidence) => {
      await this.settingsWith([]);
      await this.publish(this.phase("identity-v1"));
      await this.settingsWith(this.probes("enabled"));
      await this.settle();
      for (const [phase, origin] of [["identity-v1", A], ["identity-v2", B]]) {
        evidence[phase] = await this.publish(this.phase(phase));
        await this.settle();
        const route = await this.client.aicc.call("route.resolve", {
          api_type: "embedding.text",
          logical_model: `${PUBLIC_MODEL}@${instance(MAIN)}`,
        });
        check(
          route.origin_model_id === origin,
          `Wrong origin mapping: ${JSON.stringify(route)}`,
        );
        const call = await this.probe(PUBLIC_MODEL, MAIN, true);
        check(
          call.requests[0].body.model === UPSTREAM_MODEL,
          `Normalized public name leaked upstream: ${
            JSON.stringify(call.requests)
          }`,
        );
        evidence[`${phase}_call`] = { route, call };
      }
      await this.publish(this.phase("identity-none"));
      await this.settle();
      evidence.deleted = await this.probe(PUBLIC_MODEL, MAIN, false);
      evidence.control = await this.probe(B, MAIN, true);
      await this.publish(this.phase("identity-v1"));
      await this.settle();
      evidence.restored = await this.probe(PUBLIC_MODEL, MAIN, true);
    });
  }
  private async sourceFallback(): Promise<void> {
    await this.record("source-fallback", async (evidence) => {
      const cell = cells(await catalog()).find((c) =>
        c.driver === "openai" && c.api === "llm" && c.mode === "immediate"
      )!;
      const profile = cellProfile(cell);
      const extra = cellFiles(cell, this.config.mock_url).filter((f) =>
        f.kind !== "model_driver"
      );
      extra.find((f) => f.kind === "provider_rules")!.document
        .model_driver_overrides = { [cell.model]: `openai/${cell.model}` };
      const before = structuredClone([...this.base, ...extra]);
      const driver = before.find((f) =>
        f.kind === "model_driver" && f.id === "openai"
      )!;
      const model = driver.document.models.find((m: Json) =>
        m.id === cell.model
      );
      check(model, "Fallback fixture requires an exact OpenAI model");
      model.exclude = true;
      await this.settingsWith([]);
      evidence.before = await this.publish(before);
      await this.settingsWith([
        this.provider(
          profile,
          `${this.config.mock_url}/mock/cell/${
            encodeURIComponent(cell.id)
          }${cell.endpoint}`,
        ),
      ]);
      const params = buildT15TypedParams(
        "llm",
        `${cell.model}@${instance(profile)}`,
        this.runId,
        "immediate",
        "fallback",
      );
      await this.quota(profile, "llm", cell.method);
      let error: unknown;
      try {
        const result = await this.client.aicc.call(cell.method, params);
        if (result.status === "failed") throw new Error(JSON.stringify(result));
      } catch (e) {
        error = String(e);
      }
      check(error, "Cloud exclusion did not affect inference");
      evidence.before_call = { error };
      const after = before.filter((f) =>
        f.kind !== "model_driver" || f.id !== "openai"
      );
      evidence.diff = sourceDiff(before, after);
      evidence.after = await this.publish(after);
      check(
        evidence.after.items.items.some((x: Json) =>
          x.kind === "model_driver" && x.id === "openai" &&
          x.origin.type === "preinstalled"
        ),
        "Cloud withdrawal did not restore preinstalled Driver",
      );
      await this.settle();
      const result = await this.client.aicc.call(cell.method, {
        ...params,
        idempotency_key: `${this.runId}:fallback-restored`,
      });
      await this.track(result);
      evidence.result = await terminal(
        this.client,
        result,
        this.config.timeout_ms ?? 30_000,
      );
      assertT15ResponseMapping("llm", evidence.result, cell.contract);
      evidence.mock = await http(
        `${this.config.mock_url}/mock/cell/${
          encodeURIComponent(cell.id)
        }/__mock/requests`,
      );
      check(
        evidence.mock.requests.some((r: Json) =>
          r.method === "POST" && !r.validation_errors.length
        ),
        "Restored model never reached Mock",
      );
    });
  }
  private async ingress(): Promise<void> {
    await this.record("ingress.openai", async (evidence) => {
      await this.settingsWith([]);
      await this.publish(this.phase("baseline"));
      await this.settingsWith(this.probes("enabled"));
      await this.settle();
      await this.quota(MAIN, "embedding.text", "embedding.text");
      await this.quota(MAIN, "llm", "chat.completions.create");
      const call = (path: string, params?: Json) =>
        http(`${this.config.gateway_url}/kapi/aicc/openai/v1/${path}`, {
          method: params ? "POST" : "GET",
          headers: {
            authorization: `Bearer ${this.client.token}`,
            "content-type": "application/json",
          },
          ...(params ? { body: JSON.stringify(params) } : {}),
        });
      evidence.models = await call("models");
      const params = {
        model: `${A}@${instance(MAIN)}`,
        input: ["unchanged ingress probe"],
      };
      evidence.embedding_v1 = await call("embeddings", params);
      check(
        evidence.embedding_v1.data[0].embedding[0] === 1,
        "Ingress baseline vector mismatch",
      );
      evidence.update = await this.publish(this.phase("rules-v2"));
      await this.settle();
      evidence.embedding_v2 = await call("embeddings", params);
      check(
        evidence.embedding_v2.data[0].embedding[0] === 2,
        "Ingress did not use updated Rules",
      );
      await this.publish(this.phase("variant-v1"));
      await this.settle();
      const chat = {
        model: `${VARIANT}:reasoning-low@${instance(MAIN)}`,
        messages: [{ role: "user", content: "unchanged ingress probe" }],
        max_completion_tokens: 32,
      };
      evidence.chat_v1 = await call("chat/completions", chat);
      check(
        evidence.chat_v1.choices[0].message.content.includes("cloud-v1"),
        "Ingress baseline text mismatch",
      );
      await this.publish(this.phase("variant-v2"));
      await this.settle();
      evidence.chat_v2 = await call("chat/completions", chat);
      check(
        evidence.chat_v2.choices[0].message.content.includes("cloud-v2"),
        "Ingress did not use updated variant",
      );
      evidence.control = await this.probe(B, MAIN, true);
    });
  }
  async run(options: RunOptions): Promise<void> {
    const contracts = await catalog();
    const all = cells(contracts, true);
    const registry =
      (await this.client.aicc.call("protocol_adapter.list", {})).adapters;
    const declared = coverage(registry, all);
    await save(join(this.dir, "coverage.json"), declared);
    // Missing contracts are failures with explicit keys, not silently skipped.
    await this.record("coverage.registry", (evidence) => {
      evidence.coverage = declared;
      check(
        !declared.missing.length,
        `Protocol coverage gaps: ${JSON.stringify(declared.missing)}`,
      );
    });
    const selection = selectCases(all, options);
    const selected = selection.protocol;
    const planned = selection.ids;
    check(
      planned.length > 1 || options.case === "coverage.registry",
      "No case matched the requested filters",
    );
    await save(join(this.dir, "manifest.json"), {
      run_id: this.runId,
      cases: planned,
    });
    try {
      for (const cell of selected) await this.protocol(cell);
      for (const cell of selection.lifecycle) await this.lifecycle(cell);
      for (const cell of selection.providers) await this.realProvider(cell);
      for (const cell of selection.inflight) await this.inflight(cell);
      if (selection.extra.includes("source-fallback")) {
        await this.sourceFallback();
      }
      if (selection.extra.includes("ingress.openai")) await this.ingress();
      if (selection.extra.includes("identity.upstream-model")) {
        await this.identity();
      }
      for (const { mutation, cohort } of selection.changes) {
        await this.mutation(mutation, cohort);
      }
      const pricing = () =>
        this.pricing ??= new PricingSuite({
          config: this.config,
          runId: this.runId,
          admin: this.client.aicc,
          taskManager: this.client.taskManager,
          base: () => this.base,
          publish: (files, rejected) => this.publish(files, rejected),
          settings: (providers) => this.settingsWith(providers),
          settle: () => this.settle(),
          provider: (profile, url, enabled) =>
            this.provider(profile, url, enabled),
          track: (value) => this.track(value),
          quota: (profile, api, method, user) =>
            this.quota(profile, api, method, user),
        });
      for (const item of selection.pricing) {
        await this.record(
          item.id,
          (evidence) =>
            pricing().mutation(item.mutation, item.cohort, evidence),
        );
      }
      for (const id of selection.pricingExtras) {
        await this.record(
          id,
          (evidence) =>
            id === "pricing.credit-override"
              ? pricing().override(evidence)
              : pricing().inflight(
                id.endsWith("stream") ? "stream" : "background",
                evidence,
              ),
        );
      }
    } finally {
      for (const id of planned) {
        if (!this.results.some((r) => r.id === id)) {
          this.results.push({ id, status: "not_run", elapsed_ms: 0 });
        }
      }
      const executed = selected.filter((c) =>
        this.results.some((r) =>
          r.id === `protocol.${c.id}` && r.status === "passed"
        )
      );
      await save(
        join(this.dir, "coverage.json"),
        {
          ...coverage(registry, all, executed),
          pricing: {
            required: selectCases(all, { suite: "full", case: "pricing" }).ids
              .filter((id) => id.startsWith("pricing.")),
            selected: planned.filter((id) => id.startsWith("pricing.")),
            passed: this.results.filter((r) =>
              r.id.startsWith("pricing.") && r.status === "passed"
            ).map((r) => r.id),
            complete: selectCases(all, { suite: "full", case: "pricing" }).ids
              .filter((id) => id.startsWith("pricing."))
              .every((id) =>
                this.results.some((r) => r.id === id && r.status === "passed")
              ),
          },
        },
      );
      await reports(this.dir, this.results, {
        run_id: this.runId,
        filtered: !!(options.case || options.adapter),
        source_url: this.config.source_url,
      });
    }
  }
  async cleanup(): Promise<void> {
    if (!this.original) return;
    const errors: unknown[] = [];
    for (const task_id of this.tasks) {
      try {
        const raw = await this.client.taskManager.call("get_task", { task_id });
        if ((raw.task ?? raw).phase !== "Terminal") {
          await this.client.aicc.call("cancel", { task_id });
          await until(`cancel task ${task_id}`, async () => {
            const current = await this.client.taskManager.call("get_task", {
              task_id,
            });
            return (current.task ?? current).phase === "Terminal"
              ? true
              : undefined;
          });
        }
      } catch (e) {
        errors.push(e);
      }
    }
    try {
      if (!errors.length) {
        await restorePricingAccount(this.client.aicc, this.config.state_dir);
      }
    } catch (e) {
      errors.push(e);
    }
    try {
      await this.publish(this.base);
    } catch (e) {
      errors.push(e);
    }
    for (const key of this.quotaKeys) {
      try {
        await this.client.systemConfig.call("sys_config_delete", { key });
      } catch (e) {
        errors.push(e);
      }
    }
    try {
      await this.client.systemConfig.call("sys_config_set", {
        key: "services/aicc/settings",
        value: this.original,
      });
      await until("original settings visibility", async () => {
        const raw = await this.client.systemConfig.call("sys_config_get", {
          key: "services/aicc/settings",
        });
        return raw.value === this.original ? true : undefined;
      });
      await this.client.aicc.call("service.reload_settings", {});
    } catch (e) {
      errors.push(e);
    }
    if (errors.length) {
      throw new AggregateError(
        errors,
        "Some tasks or quota entries could not be cleaned; recovery journals retained for reset",
      );
    }
    await rm(join(this.config.state_dir, "settings-original.json"));
    await rm(join(this.config.state_dir, "tasks.json"), { force: true });
    await rm(join(this.config.state_dir, "quota-keys.json"), { force: true });
  }
}
