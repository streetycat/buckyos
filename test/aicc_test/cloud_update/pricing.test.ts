import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { catalog, cells } from "./catalog.ts";
import { instance } from "./fixtures.ts";
import { http, type Json, Rpc, until } from "./core.ts";
import { selectCases } from "./selection.ts";
import {
  creditAmount,
  creditMicro,
  overrideKey,
  PricingAccount,
  restorePricingAccount,
} from "./pricing_account.ts";
import {
  PRICE_A,
  PRICE_B,
  PRICE_CURRENCY,
  PRICE_DRIVER,
  PRICE_OTHER,
  PRICE_PROVIDER,
  PRICE_USAGE,
  pricingFiles,
  pricingMutations,
  pricingRoot,
} from "./pricing_fixtures.ts";
import { assertPricingEvent, PricingSuite } from "./pricing_suite.ts";
import { createCloudMock } from "./mock.ts";
import { sourceDiff } from "./publisher.ts";

Deno.test("pricing coverage includes file and entry CRUD in all states, fallback, rejection and inflight", async () => {
  const all = cells(await catalog());
  const full = selectCases(all, { suite: "full", case: "pricing" });
  assert.equal(full.pricing.length, pricingMutations.length * 3);
  assert.equal(full.pricingExtras.length, 3);
  const smoke = selectCases(all, { suite: "smoke", case: "pricing" });
  assert.equal(smoke.pricing.length, pricingMutations.length);
  for (const scope of ["file", "entry"]) {
    for (const op of ["add", "update", "delete"]) {
      assert.ok(full.pricing.some((c) => c.mutation.id === `${scope}-${op}`));
    }
  }
  for (const id of full.ids) {
    assert.deepEqual(
      selectCases(all, { suite: "full", case: id }).ids,
      id === "coverage.registry" ? [id] : ["coverage.registry", id],
    );
  }
  assert.equal(
    selectCases(all, { suite: "full", adapter: "claude-messages" }).pricing
      .length,
    0,
  );
});

Deno.test("pricing fixtures change only the intended file or entry and preserve controls", () => {
  const root = "https://metadata-cloud.test";
  for (const mutation of pricingMutations) {
    const before = pricingFiles(root, mutation.before),
      after = pricingFiles(root, mutation.after);
    const diff = sourceDiff(before, after);
    assert.equal(diff.length, 1, mutation.id);
    assert.equal(diff[0].key, `provider_pricing/${PRICE_PROVIDER}`);
    assert.deepEqual(
      before.find((f) => f.kind === "provider_pricing" && f.id === PRICE_OTHER),
      after.find((f) => f.kind === "provider_pricing" && f.id === PRICE_OTHER),
    );
    for (const file of after.filter((f) => f.kind !== "provider_pricing")) {
      assert.deepEqual(file, before.find((f) => f.relative === file.relative));
    }
  }
  const price = (phase: string) =>
    pricingFiles(root, phase)
      .find((f) => f.kind === "provider_pricing" && f.id === PRICE_PROVIDER)!
      .document;
  assert.equal(price("v1").pricing_basis[0].values.XTS, .01);
  assert.equal(price("entry-v2").pricing_basis[0].values.XTS, .02);
  assert.deepEqual(
    price("v1").pricing_basis[1],
    price("entry-v2").pricing_basis[1],
  );
  assert.equal(price("no-entry").pricing_basis[0].group, "sibling");
  assert.equal(price("fallback-v2").pricing_basis[0].values.XTS, .07);
  assert.equal(price("zero").pricing_basis[0].values.XTS, 0);
  assert.equal(
    price("http").pricing_basis[0].base_urls[0].startsWith("http://"),
    true,
  );
  const known =
    pricingFiles(root).find((f) =>
      f.kind === "known_provider" && f.id === PRICE_PROVIDER
    )!.document.providers[0];
  assert.deepEqual(price("v1").pricing_basis[0].base_urls, [known.base_url]);
  assert.equal(pricingRoot("http://metadata-cloud.test"), root);
  assert.throws(() =>
    pricingRoot("http://metadata-cloud.test", "http://metadata-cloud.test")
  );
  assert.throws(() =>
    pricingRoot("http://metadata-cloud.test", "https://another.test")
  );
  assert.throws(() => pricingFiles("http://metadata-cloud.test"));
});

Deno.test("pricing evidence requires actual usage, provider provenance and exact Credit independently", () => {
  const event = {
    input_tokens: PRICE_USAGE.input_tokens,
    output_tokens: 0,
    credit: "1",
    credit_status: "charged",
    finance_snapshot_json: {
      amount: .01,
      currency: PRICE_CURRENCY,
      pricing_source: "provider_basis",
      pricing_basis: {
        value: .01,
        currency: PRICE_CURRENCY,
        model_driver: PRICE_DRIVER,
      },
    },
  };
  assertPricingEvent(event, .01, 1);
  assert.throws(() => assertPricingEvent(event, .02, 1));
  assert.throws(() => assertPricingEvent(event, .01, 2));
  assert.throws(() =>
    assertPricingEvent({ ...event, input_tokens: 10 }, .01, 1)
  );
  assert.throws(() =>
    assertPricingEvent(
      {
        ...event,
        finance_snapshot_json: {
          ...event.finance_snapshot_json,
          pricing_source: "route_estimate",
        },
      },
      .01,
      1,
    )
  );
  assert.throws(() =>
    assertPricingEvent(
      {
        ...event,
        finance_snapshot_json: {
          ...event.finance_snapshot_json,
          currency: "USD",
        },
      },
      .01,
      1,
    )
  );
  const free = {
    ...event,
    credit: "0",
    credit_status: "free",
    finance_snapshot_json: null,
  };
  assertPricingEvent(free, null, 0);
  assert.throws(() =>
    assertPricingEvent(
      {
        ...free,
        finance_snapshot_json: { amount: 0, currency: PRICE_CURRENCY },
      },
      null,
      0,
    )
  );
  assert.equal(creditMicro("9007199254740993.123456"), 9007199254740993123456n);
  assert.equal(creditAmount(creditMicro("-0.000001")), "-0.000001");
});

class AccountBackend extends Rpc {
  rates: Json = { USD: 7, XTS: 9 };
  entries: Json[] = [];
  policies: Json[] = [];
  tokens: Json[] = [];
  balanceValue = 0n;
  calls: string[] = [];
  failCreateReply = false;
  failRevokeReply = false;
  constructor() {
    super("http://unused");
  }
  override call(method: string, params: Json = {}): Promise<any> {
    this.calls.push(method);
    switch (method) {
      case "price.get":
        return Promise.resolve({
          revision: 1,
          entries: this.entries,
          credit_rates: this.rates,
        });
      case "price.update":
        if (params.credit_rates) this.rates = { ...params.credit_rates };
        this.entries = [
          ...this.entries.filter((e) => !params.deletes?.includes(e.entry_key)),
          ...(params.upserts ?? []),
        ];
        return Promise.resolve({ revision: 2 });
      case "policy.definition.upsert": {
        const policy = { ...params, version: 1, policy_id: "test-policy" };
        this.policies = [policy];
        return Promise.resolve(policy);
      }
      case "api_token.create":
        assert.equal(params.kind, "group");
        this.tokens = [{
          name: params.name,
          token_id: "0000000000000001",
          state: "active",
        }];
        if (this.failCreateReply) {
          return Promise.reject(
            new Error("lost response after committed token"),
          );
        }
        return Promise.resolve({
          token: this.tokens[0],
          api_key: "private-test-key",
        });
      case "credit.recharge":
        this.balanceValue += creditMicro(params.amount);
        return Promise.resolve({});
      case "credit.adjust":
        assert.notEqual(this.tokens[0]?.state, "revoked");
        this.balanceValue += creditMicro(params.amount);
        return Promise.resolve({});
      case "credit.account.get":
        assert.notEqual(this.tokens[0]?.state, "revoked");
        return Promise.resolve({
          balance: creditAmount(this.balanceValue),
          updated_at_ms: 1,
        });
      case "api_token.list":
        return Promise.resolve({ tokens: this.tokens });
      case "api_token.revoke":
        this.tokens[0].state = "revoked";
        if (this.failRevokeReply) {
          return Promise.reject(new Error("lost revoke response"));
        }
        return Promise.resolve({});
      case "policy.catalog.list":
        return Promise.resolve({ definitions: this.policies });
      case "policy.definition.delete":
        this.policies = [];
        return Promise.resolve({});
      default:
        return Promise.reject(new Error(`Unexpected method ${method}`));
    }
  }
}
Deno.test("pricing accounts isolate credits and recovery handles lost token responses without secrets", async () => {
  for (const fail of [false, true]) {
    const state = await mkdtemp(join(tmpdir(), "pricing-account-"));
    const admin = new AccountBackend();
    admin.failCreateReply = fail;
    try {
      const account = new PricingAccount(admin, {
        state_dir: state,
        gateway_url: "http://mock.test",
      }, "run-test");
      if (fail) {
        await assert.rejects(() => account.initialize(), /lost response/);
      } else {
        await account.initialize();
        assert.equal(account.userId, "token:0000000000000001");
        assert.equal(admin.rates.XTS, 100);
        assert.equal(
          admin.policies[0].body.providers[instance(PRICE_PROVIDER)].visible,
          "all_models",
        );
        assert.equal(admin.policies[0].body.all_providers, undefined);
        admin.balanceValue -= 3_000_000n;
        await account.override(true);
        assert.equal(admin.entries[0].entry_key, overrideKey);
      }
      const journal = await readFile(
        join(state, "pricing-recovery.json"),
        "utf8",
      );
      assert.ok(!journal.includes("private-test-key"));
      admin.rates.EUR = 8;
      await restorePricingAccount(admin, state);
      assert.deepEqual(admin.rates, { USD: 7, XTS: 9, EUR: 8 });
      assert.equal(admin.tokens[0].state, "revoked");
      assert.equal(admin.balanceValue, 0n);
      assert.equal(admin.entries.length, 0);
      assert.equal(admin.policies.length, 0);
      await assert.rejects(() =>
        readFile(join(state, "pricing-recovery.json"))
      );
      await restorePricingAccount(admin, state);
    } finally {
      await rm(state, { recursive: true, force: true });
    }
  }
});
Deno.test("pricing recovery preserves concurrent rate edits and retains its journal", async () => {
  const state = await mkdtemp(join(tmpdir(), "pricing-conflict-"));
  const admin = new AccountBackend();
  try {
    await writeFile(
      join(state, "pricing-recovery.json"),
      JSON.stringify({
        token_name: "cloudtest-802-pricing-run",
        policy_name: "cloudtest-802-pricing-run",
        original_rate: 9,
      }),
    );
    admin.rates.XTS = 200;
    await assert.rejects(
      () => restorePricingAccount(admin, state),
      /Pricing recovery incomplete/,
    );
    assert.equal(admin.rates.XTS, 200);
    assert.ok(await readFile(join(state, "pricing-recovery.json")));
    admin.rates.XTS = 100;
    await restorePricingAccount(admin, state);
    assert.equal(admin.rates.XTS, 9);
  } finally {
    await rm(state, { recursive: true, force: true });
  }
});

Deno.test("pricing recovery survives a lost revoke reply after durable account closure", async () => {
  const state = await mkdtemp(join(tmpdir(), "pricing-revoke-"));
  const admin = new AccountBackend();
  delete admin.rates.XTS;
  try {
    const account = new PricingAccount(admin, {
      state_dir: state,
      gateway_url: "http://mock.test",
    }, "revoke-test");
    await account.initialize();
    admin.balanceValue -= 1_000_000n;
    admin.failRevokeReply = true;
    await assert.rejects(
      () => restorePricingAccount(admin, state),
      /Pricing recovery incomplete/,
    );
    assert.equal(admin.balanceValue, 0n);
    assert.equal(admin.tokens[0].state, "revoked");
    assert.equal(admin.rates.XTS, undefined);
    const journal = JSON.parse(
      await readFile(join(state, "pricing-recovery.json"), "utf8"),
    );
    assert.deepEqual(journal.closed_tokens, [admin.tokens[0].token_id]);
    admin.failRevokeReply = false;
    await restorePricingAccount(admin, state);
    await assert.rejects(() => readFile(join(state, "pricing-recovery.json")));
    assert.deepEqual(admin.rates, { USD: 7 });
  } finally {
    await rm(state, { recursive: true, force: true });
  }
});

Deno.test("pricing HTTPS preflight fails before publishing, replacing settings or funding accounts", async () => {
  const admin = new AccountBackend();
  let mutations = 0;
  const suite = new PricingSuite({
    config: {
      mock_url: "http://127.0.0.1",
      pricing_mock_url: "https://127.0.0.1:1",
      gateway_url: "http://127.0.0.1",
      state_dir: "/unused",
      timeout_ms: 100,
    },
    runId: "preflight",
    admin,
    taskManager: admin,
    base: () => [],
    publish: () => {
      mutations++;
      return Promise.resolve({});
    },
    settings: () => {
      mutations++;
      return Promise.resolve();
    },
    settle: () => Promise.resolve({}),
    provider: () => ({}),
    track: () => Promise.resolve(),
    quota: () => Promise.resolve(),
  });
  await assert.rejects(() => suite.mutation(pricingMutations[0], "hot", {}));
  await assert.rejects(() => suite.mutation(pricingMutations[1], "hot", {}));
  assert.equal(mutations, 0);
  assert.deepEqual(admin.calls, []);
});

Deno.test("pricing Mock uses identical fixed usage across immediate, stream and async polling", async () => {
  const { server } = await createCloudMock("http://mock.test");
  await new Promise<void>((ok) => server.listen(0, "127.0.0.1", ok));
  const origin = `http://127.0.0.1:${
    (server.address() as { port: number }).port
  }`;
  const post = (extra: Json = {}) =>
    fetch(`${origin}/mock/pricing/v1/responses`, {
      method: "POST",
      headers: {
        authorization: "Bearer mock-cloud-key",
        "content-type": "application/json",
      },
      body: JSON.stringify({ model: PRICE_A, input: "same probe", ...extra }),
    });
  try {
    const immediate = await (await post()).json();
    assert.deepEqual(immediate.usage, PRICE_USAGE);
    assert.equal(immediate.cost, undefined);
    assert.equal(immediate.usage.reported_cost, undefined);
    const gate = `${origin}/mock/__mock/gate`;
    await http(gate, {
      method: "POST",
      body: JSON.stringify({ cell: "pricing", kind: "stream" }),
    });
    const stream = await post({ stream: true });
    const reader = stream.body!.getReader();
    const first = await reader.read();
    assert.match(new TextDecoder().decode(first.value), /response.created/);
    assert.equal((await http(gate)).blocked, true);
    await http(gate, { method: "POST", body: "{}" });
    let text = "";
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      text += new TextDecoder().decode(part.value);
    }
    assert.match(text, /response.completed/);
    assert.match(text, /"input_tokens":1000000/);
    const queued = await (await post({ background: true })).json();
    assert.equal(queued.status, "queued");
    await http(gate, {
      method: "POST",
      body: JSON.stringify({ cell: "pricing", kind: "poll" }),
    });
    const polling = fetch(`${origin}/mock/pricing/v1/responses/${queued.id}`, {
      headers: { authorization: "Bearer mock-cloud-key" },
    });
    await until(
      "pricing poll held",
      async () => (await http(gate)).blocked ? true : undefined,
    );
    await http(gate, { method: "POST", body: "{}" });
    assert.deepEqual((await (await polling).json()).usage, immediate.usage);
    const bad = await post({ model: PRICE_B, input: null });
    assert.equal(bad.status, 400);
    await bad.text();
  } finally {
    await http(`${origin}/mock/__mock/gate`, { method: "POST", body: "{}" });
    server.closeAllConnections();
    await new Promise<void>((ok) => server.close(() => ok()));
  }
});
