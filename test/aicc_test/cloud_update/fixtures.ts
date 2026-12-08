import { join } from "node:path";
import { mkdir, writeFile } from "node:fs/promises";
import { type Cell, metadataFiles, sourceTemplates } from "./catalog.ts";
import { check, type Json } from "./core.ts";

export type SourceFile = {
  kind: string;
  id: string;
  document: Json;
  relative: string;
};
export const NS = "cloudtest-802";
// The same external model name is legal both as an opaque OpenAI model ID and
// as AICC's required <upstream-instance>/<model> coordinate.
export const A = `upstream/${NS}-a`, B = `${NS}-b`, C = `${NS}-c`;
export const MAIN = `${NS}-main`, OTHER = `${NS}-other`, EXTRA = `${NS}-extra`;
export const VARIANT = `${NS}-variant`;
export const instance = (profile: string) => `${profile}-instance`;
export type Mutation = {
  id: string;
  kind: string;
  scope: "file" | "entry" | "boundary";
  operation: string;
  before: string;
  after: string;
  rejected?: boolean;
  targetWorks: boolean;
  version: "v1" | "v2";
  desiredHot?: boolean;
  probe?: "variant";
};
export const mutations: Mutation[] = [
  {
    id: "driver-file-add",
    kind: "model_driver",
    scope: "file",
    operation: "add",
    before: "no-driver",
    after: "baseline",
    targetWorks: true,
    version: "v1",
  },
  {
    id: "driver-file-update",
    kind: "model_driver",
    scope: "file",
    operation: "update",
    before: "baseline",
    after: "driver-v2",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "driver-file-delete",
    kind: "model_driver",
    scope: "file",
    operation: "delete",
    before: "baseline",
    after: "no-driver",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "model-add",
    kind: "model_driver",
    scope: "entry",
    operation: "add",
    before: "no-model",
    after: "baseline",
    targetWorks: true,
    version: "v1",
  },
  {
    id: "model-update",
    kind: "model_driver",
    scope: "entry",
    operation: "update",
    before: "baseline",
    after: "driver-v2",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "model-delete",
    kind: "model_driver",
    scope: "entry",
    operation: "delete",
    before: "baseline",
    after: "no-model",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "rules-file-add",
    kind: "provider_rules",
    scope: "file",
    operation: "add",
    before: "no-rules",
    after: "baseline",
    targetWorks: true,
    version: "v1",
  },
  {
    id: "rules-file-update",
    kind: "provider_rules",
    scope: "file",
    operation: "update",
    before: "baseline",
    after: "rules-v2",
    targetWorks: true,
    version: "v2",
  },
  {
    id: "rules-file-delete",
    kind: "provider_rules",
    scope: "file",
    operation: "delete",
    before: "baseline",
    after: "no-rules",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "rule-add",
    kind: "provider_rules",
    scope: "entry",
    operation: "add",
    before: "no-rule",
    after: "baseline",
    targetWorks: true,
    version: "v1",
  },
  {
    id: "rule-update",
    kind: "provider_rules",
    scope: "entry",
    operation: "update",
    before: "baseline",
    after: "rules-v2",
    targetWorks: true,
    version: "v2",
  },
  {
    id: "rule-delete",
    kind: "provider_rules",
    scope: "entry",
    operation: "delete",
    before: "baseline",
    after: "no-rule",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "known-file-add",
    kind: "known_provider",
    scope: "file",
    operation: "add",
    before: "no-known",
    after: "baseline",
    targetWorks: true,
    version: "v1",
    desiredHot: true,
  },
  {
    id: "known-file-update",
    kind: "known_provider",
    scope: "file",
    operation: "update",
    before: "baseline",
    after: "known-v2",
    targetWorks: true,
    version: "v2",
    desiredHot: true,
  },
  {
    id: "known-file-delete",
    kind: "known_provider",
    scope: "file",
    operation: "delete",
    before: "baseline",
    after: "no-known",
    targetWorks: false,
    version: "v1",
    desiredHot: true,
  },
  {
    id: "profile-add",
    kind: "known_provider",
    scope: "entry",
    operation: "add",
    before: "no-profile",
    after: "baseline",
    targetWorks: true,
    version: "v1",
    desiredHot: true,
  },
  {
    id: "profile-update",
    kind: "known_provider",
    scope: "entry",
    operation: "update",
    before: "baseline",
    after: "known-v2",
    targetWorks: true,
    version: "v2",
    desiredHot: true,
  },
  {
    id: "profile-delete",
    kind: "known_provider",
    scope: "entry",
    operation: "delete",
    before: "baseline",
    after: "no-profile",
    targetWorks: false,
    version: "v1",
    desiredHot: true,
  },
  {
    id: "dangling-rules",
    kind: "provider_rules",
    scope: "boundary",
    operation: "delete",
    before: "baseline",
    after: "bad-rules",
    rejected: true,
    targetWorks: true,
    version: "v1",
  },
  {
    id: "dangling-model",
    kind: "model_driver",
    scope: "boundary",
    operation: "delete",
    before: "strong-reference",
    after: "bad-model",
    rejected: true,
    targetWorks: true,
    version: "v1",
  },
  {
    id: "pattern-fallback",
    kind: "provider_rules",
    scope: "boundary",
    operation: "delete",
    before: "exact-over-pattern",
    after: "pattern-fallback",
    targetWorks: true,
    version: "v1",
  },
  {
    id: "all-three-delete",
    kind: "all",
    scope: "boundary",
    operation: "delete",
    before: "baseline",
    after: "no-all",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "pattern-add",
    kind: "provider_rules",
    scope: "entry",
    operation: "add",
    before: "no-rule",
    after: "pattern-v1",
    targetWorks: true,
    version: "v1",
  },
  {
    id: "pattern-update",
    kind: "provider_rules",
    scope: "entry",
    operation: "update",
    before: "pattern-v1",
    after: "pattern-v2",
    targetWorks: true,
    version: "v2",
  },
  {
    id: "pattern-delete",
    kind: "provider_rules",
    scope: "entry",
    operation: "delete",
    before: "pattern-v1",
    after: "no-rule",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "mapping-add",
    kind: "provider_rules",
    scope: "entry",
    operation: "add",
    before: "mapping-none",
    after: "mapping-v1",
    targetWorks: true,
    version: "v1",
  },
  {
    id: "mapping-update",
    kind: "provider_rules",
    scope: "entry",
    operation: "update",
    before: "mapping-v1",
    after: "mapping-v2",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "mapping-delete",
    kind: "provider_rules",
    scope: "entry",
    operation: "delete",
    before: "mapping-v1",
    after: "mapping-none",
    targetWorks: false,
    version: "v1",
  },
  {
    id: "variant-add",
    kind: "provider_rules",
    scope: "entry",
    operation: "add",
    before: "variant-none",
    after: "variant-v1",
    targetWorks: true,
    version: "v1",
    probe: "variant",
  },
  {
    id: "variant-update",
    kind: "provider_rules",
    scope: "entry",
    operation: "update",
    before: "variant-v1",
    after: "variant-v2",
    targetWorks: true,
    version: "v2",
    probe: "variant",
  },
  {
    id: "variant-delete",
    kind: "provider_rules",
    scope: "entry",
    operation: "delete",
    before: "variant-v1",
    after: "variant-none",
    targetWorks: false,
    version: "v1",
    probe: "variant",
  },
];
function file(kind: string, id: string, document: Json): SourceFile {
  const [dir, suffix] = ({
    model_driver: ["models", ".model.json"],
    provider_rules: ["providers", ".provider.json"],
    known_provider: ["known-providers", ".known-provider.json"],
  } as Record<string, string[]>)[kind];
  return { kind, id, document, relative: `${dir}/${id}${suffix}` };
}
function header(format: string, schema = 1): Json {
  return {
    format: `buckyos.aicc.${format}-catalog`,
    schema_version: schema,
    schema_revision: format === "provider-rules" || format === "known-provider"
      ? 2
      : 1,
  };
}
export function probeFiles(root: string, phase = "baseline"): SourceFile[] {
  check(
    root.startsWith("http://"),
    "Mock root must use HTTP in this LAN test harness",
  );
  root = root.replace(/\/$/, "");
  const models: Json[] = [A, B, C].map((id) => ({
    id,
    api_types: ["embedding.text"],
    capabilities: {},
    exclude: id === A && phase === "driver-v2",
  }));
  if (["no-model", "bad-model"].includes(phase)) models.splice(0, 1);
  if (phase.startsWith("mapping-")) {
    models.splice(0, 1);
    models.find((m) => m.id === C)!.exclude = true;
  }
  const variant = phase.startsWith("variant-");
  if (variant) {
    models.push({
      id: VARIANT,
      api_types: ["llm"],
      capabilities: { reasoning: true },
      llm: {
        spec: `${NS}-variant-spec`,
        effort: "low",
        default_effort: "low",
        supported_efforts: ["low", "high"],
        stability: "stable",
        weight: 1,
      },
    });
  }
  const out: SourceFile[] = [
    file("model_driver", NS, {
      ...header("model-driver", 2),
      model_driver_id: NS,
      models,
      patterns: [],
      defaults: {},
      specs: variant ? [{ id: `${NS}-variant-spec`, direct_only: true }] : [],
    }),
    file("model_driver", `${NS}-control`, {
      ...header("model-driver", 2),
      model_driver_id: `${NS}-control`,
      models: [{ id: `${NS}-control`, api_types: ["embedding.text"] }],
      patterns: [],
      defaults: {},
      specs: [],
    }),
  ];
  for (const profile of [MAIN, OTHER, EXTRA]) {
    const ids = profile === OTHER ? [`${NS}-control`] : [A, B, C];
    const rules: Json = {
      ...header("provider-rules"),
      provider_profile_id: profile,
      static_inventory_models: ids,
      models: ids.map((id) => ({
        id,
        operations: {
          "embedding.text": profile === MAIN && id === A && phase === "rules-v2"
            ? "aicc-krpc/embedding.text"
            : "embeddings.create",
        },
        ...(profile === MAIN && id === A && phase === "rules-v2"
          ? { protocol_adapter_id: "aicc-krpc" }
          : {}),
      })),
      patterns: [{ match: "*", exclude: true }],
      variants: [],
    };
    if (profile === MAIN && phase === "no-rule") {
      rules.models = rules.models.filter((x: Json) => x.id !== A);
    }
    if (profile === MAIN && phase.startsWith("pattern-v")) {
      rules.models = rules.models.filter((x: Json) => x.id !== A);
      rules.patterns.unshift({
        match: A,
        operations: {
          "embedding.text": phase === "pattern-v2"
            ? "aicc-krpc/embedding.text"
            : "embeddings.create",
        },
        ...(phase === "pattern-v2" ? { protocol_adapter_id: "aicc-krpc" } : {}),
      });
    }
    if (
      profile === MAIN && phase.startsWith("mapping-") &&
      phase !== "mapping-none"
    ) {
      rules.model_driver_overrides = {
        [A]: `${NS}/${phase === "mapping-v2" ? C : B}`,
      };
    }
    if (variant && profile === MAIN) {
      rules.static_inventory_models.push(VARIANT);
      rules.models.push({
        id: VARIANT,
        operations: { llm: "openai-responses/responses.create" },
      });
      rules.variants = ["high", ...(phase === "variant-none" ? [] : ["low"])]
        .map((effort) => ({
          model_driver: NS,
          variant: `reasoning-${effort}`,
          match: { origin_model_id: VARIANT, variant: `reasoning-${effort}` },
          provider_options: {
            reasoning: {
              effort: effort === "low" && phase === "variant-v2"
                ? "high"
                : effort,
            },
          },
        }));
    }
    if (
      profile === MAIN &&
      ["exact-over-pattern", "pattern-fallback"].includes(phase)
    ) {
      rules.patterns = [{
        match: "*",
        operations: { "embedding.text": "embeddings.create" },
      }];
      if (phase === "exact-over-pattern") {
        rules.models[0].protocol_adapter_id = "aicc-krpc";
        rules.models[0].operations = {
          "embedding.text": "aicc-krpc/embedding.text",
        };
      } else rules.models = rules.models.filter((x: Json) => x.id !== A);
    }
    if (profile === MAIN && ["strong-reference", "bad-model"].includes(phase)) {
      rules.model_driver_overrides = { [A]: `${NS}/${A}` };
    }
    out.push(file("provider_rules", profile, rules));
  }
  const known = (profile: string): Json => ({
    provider_profile_id: profile,
    display_name: profile,
    protocol_adapter_id: "openai-embeddings",
    extra_protocol_adapters: [{ id: "openai-responses" }, { id: "aicc-krpc" }],
    discovery_behavior_id: "catalog-only",
    provider_rules_id: profile,
    base_url: `${root}/mock/probe/${
      profile === MAIN && phase === "known-v2" ? "v2" : "v1"
    }/v1`,
    credential: profile === MAIN && phase === "known-v2"
      ? { kind: "named_header", header_name: "x-cloud-version" }
      : { kind: "bearer" },
    connection: {
      region: { mode: "unsupported" },
      workspace: { mode: "unsupported" },
      account: { mode: "unsupported" },
    },
  });
  out.push(
    file("known_provider", MAIN, {
      ...header("known-provider"),
      catalog_id: MAIN,
      providers: [known(MAIN), known(EXTRA)],
    }),
  );
  out.push(
    file("known_provider", OTHER, {
      ...header("known-provider"),
      catalog_id: OTHER,
      providers: [known(OTHER)],
    }),
  );
  if (phase === "no-profile") {
    out.find((x) => x.id === MAIN && x.kind === "known_provider")!.document
      .providers.shift();
  }
  return out.filter((x) =>
    !(
      (["no-driver", "no-all"].includes(phase) && x.kind === "model_driver" &&
        x.id === NS) ||
      (["no-rules", "bad-rules", "no-all"].includes(phase) &&
        x.kind === "provider_rules" && x.id === MAIN) ||
      (["no-known", "no-rules", "no-all"].includes(phase) &&
        x.kind === "known_provider" && x.id === MAIN)
    )
  );
}

export async function baseline(root: string): Promise<SourceFile[]> {
  const files = await metadataFiles();
  for (const f of files) {
    if (f.kind === "known_provider") {
      for (const p of f.document.providers) {
        const prefix = `${root.replace(/\/$/, "")}/mock/provider/${
          encodeURIComponent(p.provider_profile_id)
        }`;
        const rewrite = (value: any): any =>
          typeof value === "string" && /^https?:\/\//.test(value)
            ? `${prefix}${new URL(value).pathname}`
            : Array.isArray(value)
            ? value.map(rewrite)
            : value && typeof value === "object"
            ? Object.fromEntries(
              Object.entries(value).map(([k, v]) => [k, rewrite(v)]),
            )
            : value;
        // Limit replacement to endpoint-bearing fields, retaining labels/help links.
        p.base_url = rewrite(p.base_url);
        p.connection = rewrite(p.connection);
        if (p.operation_base_urls) {
          p.operation_base_urls = rewrite(p.operation_base_urls);
        }
        if (p.dynamic_login_behavior_id) delete p.dynamic_login_behavior_id;
        p.ui_hints = {};
      }
    }
  }
  return [...files, ...probeFiles(root)];
}
export function cellProfile(cell: Cell): string {
  return `${NS}-${cell.id.replace(/[^a-zA-Z0-9-]/g, "-").toLowerCase()}`;
}
export function cellFiles(cell: Cell, root: string): SourceFile[] {
  const profile = cellProfile(cell);
  const spec = `${profile}-spec`;
  const sources = sourceTemplates();
  const originalRules = sources.find((f) =>
    f.kind === "provider_rules" && f.id === cell.profile
  )?.document;
  const exact = sources.filter((f) => f.kind === "model_driver").flatMap((f) =>
    (f.document.models ?? []).map((m: Json) => ({
      document: f.document,
      model: m,
    }))
  )
    .find((x) => x.model.id === cell.model);
  const origin = `${profile}-origin`;
  const model: Json = {
    ...(exact ? { ...exact.document.defaults, ...exact.model } : {}),
    id: origin,
    api_types: [cell.api],
    logical_mounts: [],
    capabilities: exact?.model.capabilities ??
      {
        vision: true,
        document: true,
        tool_call: true,
        streaming: true,
        json_schema: true,
        web_search: true,
      },
  };
  delete model.model_driver;
  if (cell.api === "llm") {
    model.llm = {
      ...(model.llm ?? {}),
      spec,
      additional_specs: [],
      effort: model.llm?.effort ?? "native",
      default_effort: model.llm?.default_effort ?? "native",
      supported_efforts: model.llm?.supported_efforts ?? ["native"],
      stability: model.llm?.stability ?? "stable",
      weight: 1,
    };
  } else delete model.llm;
  const matches = (rule: Json) => {
    const match = typeof rule.match === "string"
      ? rule.match
      : rule.match?.provider_model_id ?? rule.match?.origin_model_id;
    return typeof match === "string" &&
      new RegExp(
        `^${
          match.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*")
        }$`,
        "i",
      ).test(cell.model);
  };
  const rule: Json = structuredClone(
    originalRules?.models?.find((r: Json) => r.id === cell.model) ??
      originalRules?.patterns?.find(matches) ?? {},
  );
  delete rule.match;
  rule.id = cell.model;
  rule.protocol_adapter_id = cell.adapter;
  rule.operations = { [cell.api]: `${cell.adapter}/${cell.operation}` };
  if (cell.adapter === "llama-server-tts") {
    rule.provider_options = {
      speaker_ref_b64: cell.contract.required_body_values!.speaker_ref_b64,
      speaker_ref_text: cell.contract.required_body_values!.speaker_ref_text,
    };
  }
  return [
    file("model_driver", profile, {
      ...header("model-driver", 2),
      model_driver_id: profile,
      models: [model],
      patterns: [],
      defaults: {},
      specs: cell.api === "llm" ? [{ id: spec, direct_only: true }] : [],
    }),
    file("provider_rules", profile, {
      ...header("provider-rules"),
      provider_profile_id: profile,
      static_inventory_models: [cell.model],
      model_driver_overrides: { [cell.model]: `${profile}/${origin}` },
      models: [rule],
      patterns: [],
      variants: [],
    }),
    file("known_provider", profile, {
      ...header("known-provider"),
      catalog_id: profile,
      providers: [{
        provider_profile_id: profile,
        display_name: cell.id,
        protocol_adapter_id: cell.adapter,
        discovery_behavior_id: "catalog-only",
        provider_rules_id: profile,
        base_url: `${root.replace(/\/$/, "")}/mock/cell/${
          encodeURIComponent(cell.id)
        }${cell.endpoint}`,
        state_namespace: cell.driver === "google-gemini"
          ? "gemini"
          : cell.driver === "qwen"
          ? "qwen"
          : cell.driver,
        credential: cell.adapter === "fal-queue"
          ? { kind: "fal_key" }
          : cell.contract.auth?.kind === "header" &&
              cell.contract.auth.name.toLowerCase() !== "authorization"
          ? { kind: "named_header", header_name: cell.contract.auth.name }
          : { kind: "bearer" },
        connection: {
          region: { mode: "unsupported" },
          workspace: { mode: "unsupported" },
          account: { mode: "unsupported" },
        },
      }],
    }),
  ];
}
export async function writeSource(
  dir: string,
  files: SourceFile[],
): Promise<void> {
  for (const f of files) {
    check(
      !f.relative.includes("..") && !f.relative.startsWith("/"),
      "Invalid source path",
    );
    const path = join(dir, f.relative);
    await mkdir(join(path, ".."), { recursive: true });
    await writeFile(path, JSON.stringify(f.document, null, 2) + "\n");
  }
}
