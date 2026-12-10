import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { Readable } from "node:stream";
import { createT15MockHandler } from "../acceptance/t15_mock_provider.ts";
import { catalog, type Cell, cells, REPO } from "./catalog.ts";
import { A, B, C, NS, UPSTREAM_MODEL, VARIANT } from "./fixtures.ts";
import { check, type Json, redact } from "./core.ts";

function json(res: ServerResponse, code: number, value: unknown): void {
  res.writeHead(code, { "content-type": "application/json" });
  res.end(JSON.stringify(value));
}
async function body(req: IncomingMessage): Promise<Json> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) chunks.push(Buffer.from(chunk));
  const bytes = Buffer.concat(chunks);
  check(bytes.length <= 32 * 1024 * 1024, "Request exceeds 32 MiB");
  return bytes.length ? JSON.parse(bytes.toString()) : {};
}
export async function createCloudMock(root: string) {
  check(/^http:\/\//.test(root), "Mock public root must be an HTTP URL");
  root = root.replace(/\/$/, "");
  const contracts = await catalog();
  const all = cells(contracts);
  const handlers = new Map<string, ReturnType<typeof createT15MockHandler>>();
  const byId = new Map(all.map((c) => [c.id, c]));
  let audit: Json[] = [];
  let nativeSelection: { cell?: string; profile?: string } | undefined;
  let gate: {
    cell: string;
    kind: string;
    blocked: boolean;
    release: () => void;
    wait: Promise<void>;
  } | undefined;
  const fixture = (mime: string): Promise<Buffer> =>
    readFile(
      mime === "video/mp4"
        ? join(REPO, "test/aicc_test/cloud_update/video.mp4")
        : join(
          REPO,
          "test/aicc_test/fixtures",
          mime === "image/jpeg"
            ? "marker.jpg"
            : mime === "audio/wav"
            ? "speech_8khz_stereo.wav"
            : "transparent.png",
        ),
    );
  const make = (cell: Cell, prefix: string) =>
    createT15MockHandler(contracts, {
      initialSelection: {
        provider_driver: cell.driver,
        contract_id: cell.contract.id,
        api_type: cell.api,
        scenario: cell.mode === "stream"
          ? "stream_success"
          : cell.mode === "background"
          ? "async_success"
          : "success",
        selection_seed: cell.id,
      },
      publicBaseUrl: `${root}${prefix}`,
      artifactBytes: fixture,
    });
  const server = createServer(async (req, res) => {
    try {
      let url = new URL(req.url ?? "/", root);
      const wirePath = url.pathname;
      if (url.pathname === "/mock/__mock/select" && req.method === "POST") {
        const value = await body(req);
        check(!value.cell || byId.has(value.cell), "Unknown native cell");
        check(
          !value.profile || all.some((c) => c.profile === value.profile),
          "Unknown native profile",
        );
        nativeSelection = value;
        return json(res, 200, { ok: true });
      }
      if (
        /^\/v[12]\/(t2a_v2|speech_to_text|image_generation|music_generation|video_generation|query\/video_generation|files\/retrieve)(\/.*)?$/
          .test(url.pathname)
      ) {
        check(
          nativeSelection?.cell || nativeSelection?.profile,
          "No native endpoint selection",
        );
        const prefix = nativeSelection.cell
          ? `/mock/cell/${encodeURIComponent(nativeSelection.cell)}`
          : `/mock/provider/${encodeURIComponent(nativeSelection.profile!)}`;
        url = new URL(`${prefix}${url.pathname}${url.search}`, root);
      }
      if (url.pathname === "/mock/__mock/gate") {
        if (req.method === "POST") {
          const value = await body(req);
          gate?.release();
          gate = undefined;
          if (value.cell) {
            let release!: () => void;
            const wait = new Promise<void>((resolve) => release = resolve);
            gate = {
              cell: value.cell,
              kind: value.kind,
              blocked: false,
              release,
              wait,
            };
          }
        }
        return json(res, 200, {
          cell: gate?.cell,
          kind: gate?.kind,
          blocked: gate?.blocked ?? false,
        });
      }
      if (url.pathname === "/mock/__mock/health") {
        return json(res, 200, {
          ok: true,
          cells: all.length,
          adapters: [...new Set(all.map((c) => c.adapter))],
        });
      }
      if (url.pathname === "/mock/__mock/reset" && req.method === "POST") {
        gate?.release();
        gate = undefined;
        audit = [];
        handlers.clear();
        return json(res, 200, { ok: true });
      }
      if (url.pathname === "/mock/__mock/requests") {
        return json(res, 200, { requests: audit });
      }
      const cellRoute = url.pathname.match(/^\/mock\/cell\/([^/]+)(\/.*)?$/);
      if (cellRoute) {
        const id = decodeURIComponent(cellRoute[1]);
        const cell = byId.get(id);
        check(cell, `Unknown cell ${id}`);
        const prefix = `/mock/cell/${cellRoute[1]}`;
        req.url = `${cellRoute[2] ?? "/"}${url.search}`;
        audit.push({
          cell: id,
          method: req.method,
          path: url.pathname,
          wire_path: wirePath,
          kind: /\/artifacts\/|\/artifact\/open/.test(url.pathname)
            ? "artifact"
            : req.method === "POST"
            ? "inference"
            : "poll",
          at: new Date().toISOString(),
        });
        const active = gate?.cell === id ? gate : undefined;
        if (
          active?.kind === "poll" && req.method === "GET" &&
          !req.url.startsWith("/artifacts/")
        ) {
          active.blocked = true;
          await active.wait;
        }
        if (active?.kind === "stream" && req.method === "POST") {
          const end = res.end.bind(res);
          res.end = ((chunk: any, ...args: any[]) => {
            const text = Buffer.isBuffer(chunk)
              ? chunk.toString()
              : String(chunk ?? "");
            if (!text.includes("\n\n") || !/^(event:|data:)/.test(text)) {
              return end(chunk, ...args);
            }
            const split = text.indexOf("\n\n") + 2;
            res.write(text.slice(0, split));
            active.blocked = true;
            void active.wait.then(() => end(text.slice(split), ...args));
            return res;
          }) as typeof res.end;
        }
        if (cell.driver === "aicc") {
          if (
            req.url.startsWith(`${cell.endpoint}/artifact/open`) &&
            req.method === "POST"
          ) {
            check(
              req.headers.authorization === "Bearer mock-cloud-key",
              "Missing upstream artifact credential",
            );
            const reference = await body(req);
            check(
              typeof reference.url === "string" &&
                  reference.url.startsWith(`${root}${prefix}/artifacts/`) ||
                reference.obj_id === "chunk:123456",
              "Unknown upstream artifact",
            );
            const mime = cell.api.startsWith("audio.")
              ? "audio/wav"
              : "image/png";
            res.writeHead(200, { "content-type": mime });
            res.end(await fixture(mime));
            return;
          }
          if (req.url.startsWith("/artifacts/") && req.method === "GET") {
            check(
              !req.headers.authorization,
              "Artifact request leaked Provider authorization",
            );
            const mime = cell.api.startsWith("audio.")
              ? "audio/wav"
              : "image/png";
            res.writeHead(200, { "content-type": mime });
            res.end(await fixture(mime));
            return;
          }
          if (req.url !== cell.endpoint || req.method !== "POST") {
            return json(res, 404, { error: "Unknown AICC endpoint" });
          }
          const value = await body(req);
          check(
            value.method === cell.method &&
              value.params?.aicc_contract_version === 1,
            "Invalid AICC upstream method/version",
          );
          check(
            req.headers.authorization?.startsWith("Bearer ") || value.sys?.[1],
            "Missing AICC authentication",
          );
          audit[audit.length - 1].body = redact(value);
          const wire = JSON.parse(
            await readFile(
              join(
                REPO,
                `src/frame/aicc/src/protocol/testdata/aicc_contract/v1/responses/${cell.method}.json`,
              ),
              "utf8",
            ),
          );
          const resources = (v: any): any => {
            if (v && typeof v === "object" && v.kind === "named_object") {
              return {
                kind: "url",
                url: `${root}${prefix}/artifacts/result`,
                mime_hint: cell.api.startsWith("audio.")
                  ? "audio/wav"
                  : "image/png",
              };
            }
            if (Array.isArray(v)) return v.map(resources);
            if (v && typeof v === "object") {
              return Object.fromEntries(
                Object.entries(v).map(([k, x]) => [k, resources(x)]),
              );
            }
            return v;
          };
          wire.result = resources(wire.result);
          wire.sys = [value.sys?.[0] ?? 0];
          return json(res, 200, wire);
        }
        let handler = handlers.get(id);
        if (!handler) {
          handler = make(cell, prefix);
          handlers.set(id, handler);
        }
        return await handler(req, res);
      }
      const providerRoute = url.pathname.match(
        /^\/mock\/provider\/([^/]+)(\/.*)?$/,
      );
      if (providerRoute) {
        const profile = decodeURIComponent(providerRoute[1]);
        const candidates = all.filter((c) =>
          c.profile === profile && c.mode === "immediate" && c.driver !== "aicc"
        );
        check(candidates.length, `Unknown profile ${profile}`);
        let incoming = req;
        const path = providerRoute[2] ?? "/";
        let cell = candidates[0];
        if (req.method === "POST") {
          const chunks: Buffer[] = [];
          for await (const chunk of req) chunks.push(Buffer.from(chunk));
          const bytes = Buffer.concat(chunks), text = bytes.toString();
          check(bytes.length <= 32 * 1024 * 1024, "Request exceeds 32 MiB");
          const matches = candidates.filter((c) => {
            const pattern = c.contract.path.split(/(\{[^}]+\})/).map((p) =>
              p.startsWith("{")
                ? "[^/]+"
                : p.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
            ).join("");
            return new RegExp(`^${pattern}$`).test(path);
          });
          check(matches.length, `No ${profile} contract for ${path}`);
          const score = (c: Cell) =>
            (text.includes(c.model) ? 10 : 0) + (c.api === "llm" ? 1 : 0) +
            (c.api === "vision.ocr" && text.includes('"pages"') ? 20 : 0) +
            (c.api === "vision.caption" && text.includes('"captions"')
              ? 20
              : 0) +
            (c.api === "vision.detect" && text.includes('"detections"')
              ? 20
              : 0) +
            (c.api === "vision.segment" && text.includes('"masks"') ? 20 : 0) +
            (c.api === "image.inpaint" && text.includes("mask") ? 20 : 0);
          cell = matches.sort((a, b) => score(b) - score(a))[0];
          incoming = Readable.from([bytes]) as unknown as IncomingMessage;
          incoming.method = req.method;
          incoming.headers = req.headers;
          audit.push({
            provider: profile,
            cell: cell.id,
            path: url.pathname,
            wire_path: wirePath,
            method: req.method,
            kind: "inference",
            body: req.headers["content-type"]?.includes("application/json")
              ? redact(JSON.parse(text))
              : { bytes: bytes.length },
            headers: redact(req.headers),
          });
        }
        const key = `provider:${profile}:${cell.id}`;
        let handler = handlers.get(key);
        if (!handler) {
          handler = make(cell, `/mock/cell/${encodeURIComponent(cell.id)}`);
          handlers.set(key, handler);
        }
        incoming.url = `${path}${url.search}`;
        return await handler(incoming, res);
      }
      if (
        /^\/mock\/probe\/(v1|v2)\/v1$/.test(url.pathname) &&
        req.method === "POST"
      ) {
        const value = await body(req);
        check(
          value.method === "embedding.text" &&
            value.params?.aicc_contract_version === 1 &&
            value.sys?.[1] === "mock-cloud-key",
          "Invalid probe AICC request",
        );
        check(
          Array.isArray(value.params.items) && value.params.items.length > 0,
          "Missing probe items",
        );
        audit.push({
          kind: "inference",
          path: url.pathname,
          method: req.method,
          body: redact({ method: value.method, params: value.params }),
          version: 2,
          at: new Date().toISOString(),
        });
        return json(res, 200, {
          sys: [value.sys[0]],
          result: {
            status: "succeeded",
            task_id: "mock-embedding-v2",
            cost: { amount: 0, currency: "CREDIT" },
            data: value.params.items.map((item: Json, index: number) => ({
              id: item.id,
              index,
              embedding: [2, 0, 0],
              embedding_space_id: "cloud-probe-v2",
            })),
            usage: { input_tokens: 1, output_tokens: 0 },
          },
        });
      }
      const probe = url.pathname.match(
        /^\/mock\/probe\/(v1|v2)\/v1\/(models|embeddings|responses)$/,
      );
      if (probe) {
        check(
          req.headers.authorization === "Bearer mock-cloud-key" ||
            req.headers["x-cloud-version"] === "mock-cloud-key",
          "Invalid probe key",
        );
        if (probe[2] === "models" && req.method === "GET") {
          return json(res, 200, {
            data: [A, B, C].map((id) => ({ id, object: "model" })),
          });
        }
        check(
          req.method === "POST" &&
            ["embeddings", "responses"].includes(probe[2]),
          "Invalid probe method/path",
        );
        const value = await body(req);
        check(
          [A, B, C, `${NS}-control`, "wire-v2", VARIANT, UPSTREAM_MODEL]
            .includes(value.model),
          "Unknown probe model",
        );
        check(
          typeof value.input === "string" || Array.isArray(value.input),
          "Invalid input",
        );
        const version = probe[1] === "v2" || value.model === "wire-v2" ||
            value.reasoning?.effort === "high" ||
            req.headers["x-cloud-version"] === "mock-cloud-key"
          ? 2
          : 1;
        audit.push({
          kind: "inference",
          path: url.pathname,
          method: req.method,
          headers: redact(req.headers),
          body: redact(value),
          version,
          at: new Date().toISOString(),
        });
        if (probe[2] === "responses") {
          return json(res, 200, {
            id: "resp_cloud",
            status: "completed",
            output: [{
              type: "message",
              role: "assistant",
              content: [{
                type: "output_text",
                text: `cloud-v${version}`,
                annotations: [],
              }],
            }],
            usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
          });
        }
        const count = typeof value.input === "string" ? 1 : value.input.length;
        return json(res, 200, {
          object: "list",
          model: value.model,
          data: Array.from(
            { length: count },
            (_, index) => ({
              object: "embedding",
              index,
              embedding: [version, 0, 0],
            }),
          ),
          usage: { prompt_tokens: count, total_tokens: count },
        });
      }
      return json(res, 404, { error: "Unknown mock route" });
    } catch (error) {
      json(res, 400, { error: String(error) });
    }
  });
  return { server, cells: all };
}
