import { readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { check, type Json, Rpc } from "./core.ts";
import { instance, NS } from "./fixtures.ts";
import {
  PRICE_A,
  PRICE_CURRENCY,
  PRICE_OTHER,
  PRICE_PROVIDER,
} from "./pricing_fixtures.ts";

export function creditMicro(value: string): bigint {
  check(/^-?\d+(\.\d{1,6})?$/.test(value), `Invalid Credit amount ${value}`);
  const [whole, fraction = ""] = value.replace(/^-/, "").split(".");
  return (BigInt(whole) * 1_000_000n + BigInt(fraction.padEnd(6, "0"))) *
    (value.startsWith("-") ? -1n : 1n);
}
export function creditAmount(micro: bigint): string {
  const magnitude = micro < 0n ? -micro : micro;
  return `${micro < 0n ? "-" : ""}${magnitude / 1_000_000n}.${
    String(magnitude % 1_000_000n).padStart(6, "0")
  }`;
}
export const overrideKey = `exact:${PRICE_A}@${instance(PRICE_PROVIDER)}`;

export async function restorePricingAccount(
  admin: Rpc,
  stateDir: string,
): Promise<void> {
  const path = join(stateDir, "pricing-recovery.json");
  const state: Json | undefined = await readFile(path, "utf8").then(JSON.parse)
    .catch((e) => {
      if (e.code === "ENOENT") return undefined;
      throw e;
    });
  if (!state) return;
  check(
    state.token_name?.startsWith(`${NS}-pricing-`) &&
      state.policy_name === state.token_name,
    "Invalid pricing recovery journal",
  );
  const errors: unknown[] = [];
  try {
    const tokens = await admin.call("api_token.list", {
      include_revoked: true,
    });
    for (
      const token of tokens.tokens.filter((t: Json) =>
        t.name === state.token_name
      )
    ) {
      if (token.state === "revoked") {
        check(
          state.closed_tokens?.includes(token.token_id),
          "Token was revoked before its balance could be recovered",
        );
        continue;
      }
      const user = `token:${token.token_id}`;
      const account = await admin.call("credit.account.get", { user_id: user });
      const amount = creditMicro(account.balance);
      if (amount !== 0n) {
        await admin.call("credit.adjust", {
          user_id: user,
          adjust_id: `${state.token_name}-close-${account.updated_at_ms}`,
          amount: creditAmount(-amount),
          note: "Close Mock pricing test account",
        });
      }
      check(
        creditMicro(
          (await admin.call("credit.account.get", { user_id: user })).balance,
        ) === 0n,
        "Pricing account did not close to zero",
      );
      state.closed_tokens = [
        ...new Set([...(state.closed_tokens ?? []), token.token_id]),
      ];
      await writeFile(path, JSON.stringify(state), { mode: 0o600 });
      await admin.call("api_token.revoke", { token_id: token.token_id });
    }
  } catch (e) {
    errors.push(e);
  }
  try {
    const price = await admin.call("price.get", {});
    const rates = { ...price.credit_rates };
    const current = rates[PRICE_CURRENCY] ?? null;
    check(
      current === 100 || current === state.original_rate,
      "Pricing test currency was changed concurrently; recovery journal retained",
    );
    if (state.original_rate === null) delete rates[PRICE_CURRENCY];
    else rates[PRICE_CURRENCY] = state.original_rate;
    const override = price.entries.find((e: Json) =>
      e.entry_key === overrideKey
    );
    check(
      !override || override.note === state.token_name,
      "Pricing override changed concurrently",
    );
    await admin.call("price.update", {
      expected_revision: price.revision,
      credit_rates: rates,
      deletes: override ? [overrideKey] : [],
    });
  } catch (e) {
    errors.push(e);
  }
  try {
    const catalog = await admin.call("policy.catalog.list", {
      scope: "manage",
    });
    for (
      const policy of catalog.definitions.filter((d: Json) =>
        d.name === state.policy_name
      )
    ) {
      await admin.call("policy.definition.delete", {
        policy_id: policy.policy_id,
        expected_version: policy.version,
      });
    }
  } catch (e) {
    errors.push(e);
  }
  if (errors.length) {
    throw new AggregateError(errors, "Pricing recovery incomplete");
  }
  await rm(path);
}

export class PricingAccount {
  rpc!: Rpc;
  userId!: string;
  private started = false;
  private policy!: Json;
  readonly name: string;
  constructor(private admin: Rpc, private config: Json, runId: string) {
    this.name = `${NS}-pricing-${runId}`;
  }
  async initialize(): Promise<void> {
    if (this.rpc) return;
    check(
      !this.started,
      "Pricing account initialization failed; recovery is required",
    );
    this.started = true;
    const price = await this.admin.call("price.get", {});
    check(
      !price.entries.some((e: Json) => e.entry_key === overrideKey),
      "Test pricing override already exists",
    );
    const journal = {
      token_name: this.name,
      policy_name: this.name,
      original_rate: price.credit_rates?.[PRICE_CURRENCY] ?? null,
    };
    await writeFile(
      join(this.config.state_dir, "pricing-recovery.json"),
      JSON.stringify(journal),
      { mode: 0o600, flag: "wx" },
    );
    const policy = await this.admin.call("policy.definition.upsert", {
      name: this.name,
      enabled: true,
      body: {
        price_coefficient: 1,
        providers: {
          [instance(PRICE_PROVIDER)]: { visible: "all_models" },
          [instance(PRICE_OTHER)]: { visible: "all_models" },
        },
      },
    });
    this.policy = policy;
    const token = await this.admin.call("api_token.create", {
      name: this.name,
      kind: "group",
      policy_id: policy.policy_id,
    });
    this.userId = `token:${token.token.token_id}`;
    await this.admin.call("price.update", {
      expected_revision: price.revision,
      credit_rates: { ...price.credit_rates, [PRICE_CURRENCY]: 100 },
    });
    await this.admin.call("credit.recharge", {
      user_id: this.userId,
      recharge_id: `${this.name}-initial`,
      amount: "10000",
      note: "Mock pricing test credits",
    });
    this.rpc = new Rpc(
      `${this.config.gateway_url.replace(/\/$/, "")}/kapi/aicc`,
      token.api_key,
    );
  }
  async balance(): Promise<bigint> {
    return creditMicro(
      (await this.admin.call("credit.account.get", { user_id: this.userId }))
        .balance,
    );
  }
  async coefficient(value: number): Promise<void> {
    this.policy = await this.admin.call("policy.definition.upsert", {
      policy_id: this.policy.policy_id,
      name: this.name,
      enabled: true,
      body: { ...this.policy.body, price_coefficient: value },
      expected_version: this.policy.version,
    });
  }
  async override(enabled: boolean): Promise<void> {
    const price = await this.admin.call("price.get", {});
    await this.admin.call("price.update", {
      expected_revision: price.revision,
      ...(enabled
        ? {
          upserts: [{
            entry_key: overrideKey,
            pricing: { input_token: 3, output_token: 3 },
            note: this.name,
          }],
        }
        : { deletes: [overrideKey] }),
    });
  }
}
