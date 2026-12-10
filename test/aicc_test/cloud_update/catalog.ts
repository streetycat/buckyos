import { readdir, readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import {
  loadProviderProtocolCatalog,
  type ProviderProtocolCatalog,
  type ProviderProtocolContract,
} from "../acceptance/provider_protocol_contracts.ts";
import { check, type Json } from "./core.ts";
import { supplement } from "./supplemental.ts";

export const REPO = fileURLToPath(new URL("../../../", import.meta.url));
export const METADATA = join(REPO, "src/frame/aicc/driver_metadata");
let templates: Awaited<ReturnType<typeof metadataFiles>> = [];
export function sourceTemplates(): typeof templates {
  return structuredClone(templates);
}
export type Cell = {
  id: string;
  driver: string;
  profile: string;
  adapter: string;
  operation: string;
  api: string;
  method: string;
  mode: string;
  model: string;
  contract: ProviderProtocolContract;
  endpoint: string;
};
export const methodFor = (
  api: string,
) => ({
  llm: "chat.completions.create",
  decision: "decision.evaluate",
  "image.txt2img": "images.generate",
}[api] ?? api);
export function adapterFor(driver: string, operation: string): string {
  if (operation.startsWith("ark.")) return "doubao-media";
  if (
    operation.startsWith("asr.recognize") || operation === "tts.unidirectional"
  ) return "doubao-speech";
  if (operation.startsWith("dashscope.")) return "bailian-media";
  if (driver === "minimax") {
    return operation === "messages.create"
      ? "legacy-claude-messages"
      : "minimax-media";
  }
  if (operation === "videos.generate") return "glm-video";
  if (
    driver === "openrouter" &&
    [
      "images.generate",
      "chat.completions.create",
      "decisions.create",
      "videos.create",
      "audio.speech",
    ].includes(operation)
  ) return "openrouter-native";
  return ({
    "responses.create": driver === "qwen"
      ? "bailian-responses"
      : driver === "openrouter"
      ? "openrouter-responses"
      : "openai-responses",
    "responses.background": "openai-responses",
    "messages.create": "claude-messages",
    "chat.completions.create": "legacy-openai-chat-completions",
    "embeddings.create": "openai-embeddings",
    "images.generate": "openai-images",
    "images.edit": "openai-images",
    "audio.speech": "openai-audio",
    "audio.transcriptions": "openai-audio",
    "videos.create": "openai-videos",
    "rerank.create": "rerank",
    "queue.submit": "fal-queue",
    "interactions.create": "gemini-interactions",
    "interactions.background": "gemini-interactions",
    "models.embedContent": "gemini-generate-content",
    "models.batchEmbedContents": "gemini-generate-content",
    "systemone.evaluate": "typesafe-systemone",
  } as Record<string, string>)[operation] ?? operation;
}

export async function catalog(): Promise<ProviderProtocolCatalog> {
  templates = await metadataFiles();
  const value = structuredClone(await loadProviderProtocolCatalog());
  for (const p of value.providers) {
    if (p.provider_profile_id === "qwen") p.provider_profile_id = "bailian";
    for (const c of p.contracts) {
      c.protocol_adapter_id = adapterFor(p.provider_driver, c.operation);
      if (
        c.protocol_adapter_id === "legacy-claude-messages" && c.required_headers
      ) delete c.required_headers["anthropic-version"];
      if (c.operation === "models.batchEmbedContents") {
        c.canonical_request_overrides = {
          ...c.canonical_request_overrides,
          items: [{ type: "text", id: "first", text: "cloud first" }, {
            type: "text",
            id: "second",
            text: "cloud second",
          }],
        };
      }
    }
  }
  // These are distinct supported clients, even where the existing acceptance
  // suite previously exercised only one provider's variant of the same wire.
  const openai = value.providers.find((p) => p.provider_driver === "openai")!;
  const kimi = value.providers.find((p) => p.provider_driver === "kimi")!;
  openai.contracts.push({
    ...structuredClone(kimi.contracts[0]),
    id: "cloud.openai.chat",
    protocol_adapter_id: "openai-chat-completions",
    auth: { kind: "header", name: "authorization", prefix: "Bearer " },
  });
  const claude = value.providers.find((p) => p.provider_driver === "claude")!;
  claude.contracts.push({
    ...structuredClone(claude.contracts[0]),
    id: "cloud.claude.legacy",
    protocol_adapter_id: "legacy-claude-messages",
    required_headers: {},
  });
  openai.contracts.push({
    ...structuredClone(
      openai.contracts.find((c) => c.operation === "audio.speech")!,
    ),
    id: "cloud.openai.audio.legacy",
    protocol_adapter_id: "legacy-openai-audio",
  });
  const gemini = value.providers.find((p) =>
    p.provider_driver === "google-gemini"
  )!;
  const source = gemini.contracts.find((c) =>
    c.operation === "interactions.create"
  )!;
  gemini.contracts.push({
    ...structuredClone(source),
    id: "cloud.gemini.generate",
    protocol_adapter_id: "gemini-generate-content",
    operation: "models.generateContent",
    api_types: ["llm", "vision.caption", "vision.ocr"],
    path: "/v1beta/models/{model}:generateContent",
    stream_protocol: undefined,
    async_protocol: undefined,
    required_body_fields: ["contents"],
    allowed_body_fields: [
      "contents",
      "systemInstruction",
      "generationConfig",
      "tools",
      "toolConfig",
      "safetySettings",
    ],
    body_field_types: { contents: ["array"] },
    required_body_paths: [],
    forbidden_body_paths: [],
    required_body_values: {},
    success_fixture: {
      candidates: [{
        content: { role: "model", parts: [{ text: "cloud-gemini" }] },
        finishReason: "STOP",
      }],
      usageMetadata: {
        promptTokenCount: 10,
        candidatesTokenCount: 5,
        totalTokenCount: 15,
      },
    },
  });
  const video = gemini.contracts.find((c) => c.async_protocol === "google_lro");
  if (video) {
    gemini.contracts.push({
      ...structuredClone(video),
      id: "cloud.gemini.predict",
      protocol_adapter_id: "gemini-generate-content",
      operation: "models.predictLongRunning",
    });
  }
  supplement(value);
  return value;
}

export function cells(value: ProviderProtocolCatalog, full = true): Cell[] {
  const out: Cell[] = [];
  for (const p of value.providers) {
    for (const c of p.contracts) {
      for (const api of c.api_types) {
        const model = c.test_model_ids?.[api] ?? p.test_model_ids[api];
        check(
          model,
          `${p.provider_driver}/${c.id}/${api}: missing model fixture`,
        );
        for (
          const mode of c.execution_modes ??
            [
              "immediate",
              ...(full && c.stream_protocol && api === "llm" ? ["stream"] : []),
              ...(full && c.async_protocol ? ["background"] : []),
            ]
        ) {
          out.push({
            id: `${p.provider_driver}.${c.id}.${api}.${mode}`,
            driver: p.provider_driver,
            profile: p.provider_profile_id,
            adapter: c.protocol_adapter_id,
            operation: c.operation === "models.batchEmbedContents"
              ? "models.embedContent"
              : c.operation,
            api,
            method: methodFor(api),
            mode,
            model,
            contract: c,
            endpoint: p.operation_endpoint_paths?.[c.operation] ??
              p.endpoint_path,
          });
        }
      }
    }
  }
  // AICC is a real upstream protocol client and uses its checked-in versioned
  // wire fixtures, rather than pretending it speaks OpenAI.
  for (
    const name of [
      "chat.completions.create",
      "decision.evaluate",
      "embedding.text",
      "embedding.multimodal",
      "rerank",
      "images.generate",
      "image.img2img",
      "image.inpaint",
      "image.upscale",
      "image.bg_remove",
      "audio.tts",
      "audio.asr",
      "audio.caption",
      "audio.enhance",
      "audio.music",
      "vision.caption",
      "vision.ocr",
      "vision.detect",
      "vision.segment",
      "agent.computer_use",
    ]
  ) {
    const api = name === "chat.completions.create"
      ? "llm"
      : name === "decision.evaluate"
      ? "decision"
      : name === "images.generate"
      ? "image.txt2img"
      : name;
    out.push({
      id: `aicc.${name}.immediate`,
      driver: "aicc",
      profile: "aicc",
      adapter: "aicc-krpc",
      operation: name,
      api,
      method: name,
      mode: "immediate",
      model: "upstream/cloud-aicc-model",
      endpoint: "/kapi/aicc",
      contract: {
        id: `cloud.aicc.${name}`,
        protocol_adapter_id: "aicc-krpc",
        operation: name,
        api_types: [api],
      } as ProviderProtocolContract,
    });
  }
  return out;
}
export async function registeredIds(): Promise<string[]> {
  const text = await readFile(
    join(REPO, "src/frame/aicc/protocol_clients.md"),
    "utf8",
  );
  const section = text.split("<!-- BEGIN GENERATED CLIENTS -->")[1].split(
    "<!-- END GENERATED CLIENTS -->",
  )[0];
  return [...section.matchAll(/^\| `([^`]+)`/gm)].map((x) => x[1]);
}
export function coverage(
  registry: Json[],
  planned: Cell[],
  executed: Cell[] = [],
): Json {
  const missing: Json[] = [];
  for (const adapter of registry) {
    const matching = planned.filter((c) =>
      c.adapter === adapter.protocol_adapter_id
    );
    if (!matching.length) {
      missing.push({
        adapter: adapter.protocol_adapter_id,
        reason: "no contract",
      });
    }
    for (const operation of adapter.operations ?? []) {
      for (const api of operation.api_types ?? []) {
        const key =
          `${adapter.protocol_adapter_id}/${operation.operation_id}/${api}`;
        if (
          !matching.some((c) => `${c.adapter}/${c.operation}/${c.api}` === key)
        ) missing.push({ key, reason: "no contract" });
      }
      const operationCells = matching.filter((c) =>
        c.operation === operation.operation_id
      );
      for (const mode of operation.execution_modes ?? []) {
        if (
          (mode === "stream" &&
            !operationCells.some((c) => c.mode === "stream")) ||
          (mode === "native_task" &&
            !operationCells.some((c) => c.contract.async_protocol))
        ) {
          missing.push({
            key:
              `${adapter.protocol_adapter_id}/${operation.operation_id}/${mode}`,
            reason: "execution mode has no contract",
          });
        }
      }
    }
  }
  for (const c of planned) {
    if (!registry.some((a) => a.protocol_adapter_id === c.adapter)) {
      missing.push({
        key: c.id,
        reason: "contract refers to unregistered adapter",
      });
    }
  }
  return {
    registered: registry.length,
    planned: planned.length,
    executed: executed.length,
    complete: !missing.length &&
      planned.every((c) => executed.some((x) => x.id === c.id)),
    missing,
    cells: planned.map((c) => ({
      id: c.id,
      adapter: c.adapter,
      operation: c.operation,
      api: c.api,
      executed: executed.some((x) => x.id === c.id),
    })),
  };
}
export async function metadataFiles(): Promise<
  Array<{ kind: string; id: string; document: Json; relative: string }>
> {
  const layout = JSON.parse(
    await readFile(join(METADATA, "feed.layout.json"), "utf8"),
  );
  const result = [];
  for (const entry of layout.kinds) {
    for (const name of await readdir(join(METADATA, entry.dir))) {
      if (!name.endsWith(entry.suffix)) {
        continue;
      }
      const relative = `${entry.dir}/${name}`;
      const document = JSON.parse(
        await readFile(join(METADATA, relative), "utf8"),
      );
      result.push({
        kind: entry.kind,
        id: document[entry.id_field],
        document,
        relative,
      });
    }
  }
  return result;
}
