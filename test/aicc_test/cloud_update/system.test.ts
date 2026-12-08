import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { generateKeyPairSync, verify } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { catalog, cells, coverage, registeredIds, REPO } from "./catalog.ts";
import {
  A,
  B,
  baseline,
  EXTRA,
  MAIN,
  mutations,
  NS,
  probeFiles,
} from "./fixtures.ts";
import { createCloudMock } from "./mock.ts";
import { digest, http, redact, reports } from "./core.ts";
import { command, lock, Publisher, sourceDiff } from "./publisher.ts";

Deno.test("all registered adapters have explicit contracts; runtime operation gaps fail closed", async () => {
  const all = cells(await catalog());
  const ids = await registeredIds();
  assert.ok(ids.length > 0);
  assert.equal(new Set(ids).size, ids.length);
  assert.deepEqual(
    coverage(ids.map((protocol_adapter_id) => ({ protocol_adapter_id })), all)
      .missing,
    [],
  );
  const gap = coverage([
    ...ids.map((protocol_adapter_id) => ({ protocol_adapter_id })),
    {
      protocol_adapter_id: "new-adapter",
      operations: [{ operation_id: "new-op", api_types: ["llm"] }],
    },
  ], all);
  assert.equal(gap.missing.length, 2);
  assert.ok(all.some((c) => c.adapter === "bailian-responses"));
  assert.ok(all.some((c) => c.adapter === "legacy-openai-audio"));
  assert.ok(all.some((c) => c.adapter === "llama-server-tts"));
  assert.equal(new Set(all.map((c) => c.id)).size, all.length);
});

Deno.test("file and entry mutations preserve in-file controls and referential boundary cases", () => {
  const root = "http://mock.test";
  for (const kind of ["model_driver", "provider_rules", "known_provider"]) {
    for (const scope of ["file", "entry"]) {
      for (const operation of ["add", "update", "delete"]) {
        assert.ok(
          mutations.some((m) =>
            m.kind === kind && m.scope === scope && m.operation === operation
          ),
          `${kind}/${scope}/${operation}`,
        );
      }
    }
  }
  const modelDeleted = probeFiles(root, "no-model").find((f) =>
    f.kind === "model_driver" && f.id === NS
  )!;
  assert.ok(!modelDeleted.document.models.some((m: any) => m.id === A));
  assert.ok(modelDeleted.document.models.some((m: any) => m.id === B));
  const profileDeleted = probeFiles(root, "no-profile").find((f) =>
    f.kind === "known_provider" && f.id === MAIN
  )!;
  assert.deepEqual(
    profileDeleted.document.providers.map((p: any) => p.provider_profile_id),
    [EXTRA],
  );
  const modelUpdate = sourceDiff(
    probeFiles(root),
    probeFiles(root, "driver-v2"),
  );
  assert.equal(modelUpdate.length, 1);
  assert.equal(modelUpdate[0].key, `model_driver/${NS}`);
  const ruleDeleted = probeFiles(root, "no-rule").find((f) =>
    f.kind === "provider_rules" && f.id === MAIN
  )!;
  assert.ok(ruleDeleted.document.models.some((m: any) => m.id === B));
  assert.ok(
    probeFiles(root, "bad-rules").some((f) =>
      f.kind === "known_provider" && f.id === MAIN
    ),
  );
  assert.ok(
    !probeFiles(root, "no-rules").some((f) =>
      f.kind === "known_provider" && f.id === MAIN
    ),
  );
});

Deno.test("all published endpoint fields are confined to the mock origin", async () => {
  const files = await baseline("http://mock.test");
  const urls: string[] = [];
  const collect = (v: any) => {
    if (typeof v === "string" && /^https?:/.test(v)) urls.push(v);
    else if (Array.isArray(v)) v.forEach(collect);
    else if (v && typeof v === "object") Object.values(v).forEach(collect);
  };
  for (const f of files.filter((f) => f.kind === "known_provider")) {
    for (const p of f.document.providers) {
      collect(p.base_url);
      collect(p.connection);
      collect(p.operation_base_urls);
    }
  }
  assert.ok(urls.length > 20);
  assert.ok(urls.every((url) => new URL(url).origin === "http://mock.test"));
});

async function withMock(fn: (origin: string) => Promise<void>): Promise<void> {
  const { server } = await createCloudMock("http://mock.test");
  await new Promise<void>((ok) => server.listen(0, "127.0.0.1", ok));
  const address = server.address() as { port: number };
  try {
    await fn(`http://127.0.0.1:${address.port}`);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((ok, fail) =>
      server.close((e) => e ? fail(e) : ok())
    );
  }
}
Deno.test("V1/V2 probe behavior is immutable and derived from actual wire model, endpoint and credential", async () => {
  await withMock(async (origin) => {
    const call = (
      model: string,
      version = "v1",
      headers = { authorization: "Bearer mock-cloud-key" },
    ) =>
      http(`${origin}/mock/probe/${version}/v1/embeddings`, {
        method: "POST",
        headers: { "content-type": "application/json", ...headers },
        body: JSON.stringify({ model, input: ["same"] }),
      });
    assert.equal((await call(A)).data[0].embedding[0], 1);
    assert.equal((await call("wire-v2")).data[0].embedding[0], 2);
    assert.equal((await call(A, "v2")).data[0].embedding[0], 2);
    assert.equal((await call(B)).data[0].embedding[0], 1);
    await assert.rejects(() => call("unknown"));
    const records = (await http(`${origin}/mock/__mock/requests`)).requests;
    assert.equal(records.length, 4);
    assert.ok(
      records.every((r: any) => r.headers.authorization === "[REDACTED]"),
    );
    await http(`${origin}/mock/__mock/reset`, { method: "POST" });
    assert.equal(
      (await http(`${origin}/mock/__mock/requests`)).requests.length,
      0,
    );
  });
});
Deno.test("native protocol handlers are isolated; strict validation catches malformed requests", async () => {
  const all = cells(await catalog());
  const a = all.find((c) => c.driver === "typesafe")!;
  const b = all.find((c) => c.driver === "openai" && c.api === "llm")!;
  await withMock(async (origin) => {
    const path = (id: string) =>
      `${origin}/mock/cell/${encodeURIComponent(id)}`;
    const bad = await fetch(`${path(a.id)}/v1/systemone`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer fake",
      },
      body: JSON.stringify({}),
    });
    assert.notEqual(bad.status, 200);
    const audit = await http(`${path(a.id)}/__mock/requests`);
    assert.ok(audit.requests.some((r: any) => r.validation_errors.length));
    const other = await http(`${path(b.id)}/__mock/requests`);
    assert.equal(other.requests.length, 0);
    assert.equal(other.selection.contract_id, b.contract.id);
    const unknown = await fetch(
      `${origin}/mock/cell/no-such-cell/v1/responses`,
      { method: "POST" },
    );
    assert.equal(unknown.status, 400);
  });
});
Deno.test("exclusive lock, redacted evidence, and escaped report survive failed cases", async () => {
  const dir = await mkdtemp(join(tmpdir(), "cloud-system-"));
  try {
    const release = await lock(dir);
    await assert.rejects(() => lock(dir), /Another run/);
    await release();
    await (await lock(dir))();
    const secret = redact({
      authorization: "secret",
      nested: { inline_secret: "key" },
    });
    assert.equal(secret.authorization, "[REDACTED]");
    await reports(dir, [{
      id: "bad-case",
      status: "failed",
      elapsed_ms: 1,
      error: "<script>",
    }, { id: "unreached", status: "not_run", elapsed_ms: 0 }]);
    const html = await readFile(join(dir, "summary.html"), "utf8");
    assert.ok(html.includes("&lt;script>"));
    assert.ok(!html.includes("<script>"));
    assert.equal(
      JSON.parse(await readFile(join(dir, "report.json"), "utf8")).not_run,
      1,
    );
    assert.equal(digest("fixed"), digest("fixed"));
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

Deno.test({
  name:
    "real cloud publisher signs monotonic file/entry updates and restores deletions",
  ignore: !Deno.env.get("PROVIDER_METADATA_CLOUD_BIN"),
  async fn() {
    const dir = await mkdtemp(join(tmpdir(), "cloud-signed-"));
    try {
      const binary = Deno.env.get("PROVIDER_METADATA_CLOUD_BIN")!;
      const keys = generateKeyPairSync("ed25519");
      const key = join(dir, "key.pem"), config = join(dir, "cloud.json");
      await writeFile(
        key,
        keys.privateKey.export({ type: "pkcs8", format: "pem" }),
        { mode: 0o600 },
      );
      await command([
        binary,
        "--config",
        config,
        "init",
        "--host",
        "mock.test",
        "--data-dir",
        join(dir, "data"),
        "--signing-key-path",
        key,
        "--signing-kid",
        "did:web:mock.test#feed-1",
        "--publisher",
        "did:web:mock.test",
      ]);
      const publisher = new Publisher({
        binary,
        config,
        inbox: join(dir, "data/inbox"),
        state_dir: join(dir, "state"),
      });
      const base = (await baseline("http://mock.test")).filter((f) =>
        !f.id.startsWith(NS)
      );
      let previous = 0, control: string | undefined;
      for (
        const phase of [
          "baseline",
          "no-model",
          "rules-v2",
          "no-all",
          "baseline",
        ]
      ) {
        const result = await publisher.publish([
          ...base,
          ...probeFiles("http://mock.test", phase),
        ]);
        assert.ok(result.claims.iat > previous);
        previous = result.claims.iat;
        const jwt = (await readFile(
          join(dir, "data/public/aicc/stable/snapshot.jwt"),
          "utf8",
        )).trim().split(".");
        assert.ok(
          verify(
            null,
            Buffer.from(`${jwt[0]}.${jwt[1]}`),
            keys.publicKey,
            Buffer.from(jwt[2], "base64url"),
          ),
        );
        const other = result.claims.items.find((x: any) =>
          x.kind === "known_provider" && x.id.endsWith("-other")
        );
        if (control) assert.equal(other.obj_id, control);
        control = other.obj_id;
        assert.equal(
          result.claims.items.some((x: any) =>
            x.kind === "model_driver" && x.id === NS
          ),
          phase !== "no-all",
        );
      }
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  },
});

Deno.test("unreachable environment produces a failed report and enumerates unexecuted cases", async () => {
  const dir = await mkdtemp(join(tmpdir(), "cloud-offline-"));
  try {
    const config = {
      test_environment: true,
      gateway_url: "http://127.0.0.1:1",
      source_url: "http://127.0.0.1:1",
      mock_url: "http://127.0.0.1:1",
      state_dir: join(dir, "state"),
      report_dir: join(dir, "reports"),
      token_env: "MOCK_CLOUD_UNIT_TOKEN",
      publisher: {},
    };
    const path = join(dir, "config.json");
    await writeFile(path, JSON.stringify(config));
    const result = await new Deno.Command(Deno.execPath(), {
      args: [
        "run",
        "--node-modules-dir=auto",
        "--allow-all",
        new URL("./cli.ts", import.meta.url).pathname,
        "run",
        "--config",
        path,
      ],
      env: { MOCK_CLOUD_UNIT_TOKEN: "unit-token" },
      stdout: "piped",
      stderr: "piped",
    }).output();
    assert.equal(result.code, 1);
    const runs = await readdir(config.report_dir);
    const report = JSON.parse(
      await readFile(join(config.report_dir, runs[0], "report.json"), "utf8"),
    );
    assert.equal(report.failed, 1);
    assert.ok(report.not_run > 20);
    assert.ok(
      report.results.some((r: any) =>
        r.id === "model-delete.hot" && r.status === "not_run"
      ),
    );
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

Deno.test("AICC native artifacts remain on the mounted route and contain real fixture bytes", async () => {
  const all = cells(await catalog());
  const cell = all.find((c) => c.driver === "aicc" && c.api === "audio.tts")!;
  await withMock(async (origin) => {
    const mount = `/mock/cell/${encodeURIComponent(cell.id)}`;
    const value = await http(`${origin}${mount}${cell.endpoint}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: "Bearer mock-cloud-key",
      },
      body: JSON.stringify({
        method: cell.method,
        params: {
          aicc_contract_version: 1,
          exact_model: "upstream-model",
          text: "hello",
        },
        sys: [72],
      }),
    });
    assert.equal(value.sys[0], 72);
    const url = new URL(value.result.audio.url);
    assert.ok(url.pathname.startsWith(`${mount}/artifacts/`));
    const artifact = await fetch(`${origin}${url.pathname}`);
    assert.equal(artifact.headers.get("content-type"), "audio/wav");
    assert.equal(
      digest(new Uint8Array(await artifact.arrayBuffer())),
      digest(
        await readFile(
          join(REPO, "test/aicc_test/fixtures/speech_8khz_stereo.wav"),
        ),
      ),
    );
  });
});

Deno.test("Gemini generateContent SSE uses its native URL/query instead of an OpenAI stream flag", async () => {
  const cell = cells(await catalog()).find((c) =>
    c.contract.id === "cloud.gemini.generate.stream"
  )!;
  await withMock(async (origin) => {
    const path = cell.contract.path.replace("{model}", cell.model);
    const response = await fetch(
      `${origin}/mock/cell/${encodeURIComponent(cell.id)}${path}?alt=sse`,
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-goog-api-key": "fake",
        },
        body: JSON.stringify({
          contents: [{ role: "user", parts: [{ text: "hello" }] }],
        }),
      },
    );
    const text = await response.text();
    assert.equal(response.status, 200, text);
    assert.equal(response.headers.get("content-type"), "text/event-stream");
    assert.ok(text.startsWith("data: "));
  });
});
