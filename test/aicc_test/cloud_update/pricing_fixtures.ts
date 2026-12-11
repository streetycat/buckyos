import { NS, type SourceFile } from "./fixtures.ts";
import { check } from "./core.ts";

export const PRICE_PROVIDER = `${NS}-pricing`;
export const PRICE_OTHER = `${NS}-pricing-other`;
export const PRICE_DRIVER = `${NS}-pricing-driver`;
export const PRICE_A = `${NS}-price-a`;
export const PRICE_B = `${NS}-price-b`;
export const PRICE_C = `${NS}-price-c`;
export const PRICE_USAGE = {
  input_tokens: 1_000_000,
  output_tokens: 0,
  total_tokens: 1_000_000,
};
export const PRICE_CURRENCY = "XTS";
export type PricingMutation = {
  id: string;
  before: string;
  after: string;
  price: number | null;
  sibling: number | null;
  rejected?: boolean;
};
export const pricingMutations: PricingMutation[] = [
  { id: "file-add", before: "no-file", after: "v1", price: .01, sibling: .03 },
  {
    id: "file-update",
    before: "v1",
    after: "file-v2",
    price: .02,
    sibling: .06,
  },
  {
    id: "file-delete",
    before: "v1",
    after: "no-file",
    price: null,
    sibling: null,
  },
  {
    id: "entry-add",
    before: "no-entry",
    after: "v1",
    price: .01,
    sibling: .03,
  },
  {
    id: "entry-update",
    before: "v1",
    after: "entry-v2",
    price: .02,
    sibling: .03,
  },
  {
    id: "entry-delete",
    before: "v1",
    after: "no-entry",
    price: null,
    sibling: .03,
  },
  {
    id: "url-mismatch",
    before: "v1",
    after: "url-mismatch",
    price: null,
    sibling: .03,
  },
  {
    id: "entry-fallback",
    before: "fallback-v1",
    after: "fallback-v2",
    price: .07,
    sibling: .03,
  },
  { id: "explicit-zero", before: "v1", after: "zero", price: 0, sibling: .03 },
  {
    id: "invalid-price",
    before: "v1",
    after: "negative",
    price: .01,
    sibling: .03,
    rejected: true,
  },
  {
    id: "http-rejected",
    before: "v1",
    after: "http",
    price: .01,
    sibling: .03,
    rejected: true,
  },
];
export function pricingRoot(mock: string, configured?: string): string {
  const url = new URL(configured ?? mock.replace(/^http:/, "https:"));
  check(
    url.protocol === "https:" && url.hostname === new URL(mock).hostname &&
      !url.username && !url.password && !url.search && !url.hash &&
      url.pathname === "/",
    "pricing_mock_url must be an HTTPS origin on the Mock hostname",
  );
  return url.origin;
}
export function pricingFiles(
  root: string,
  phase = "v1",
  mode = "immediate",
): SourceFile[] {
  check(
    new URL(root).protocol === "https:",
    "Pricing fixtures require an HTTPS Mock origin",
  );
  const file = (
    kind: string,
    id: string,
    document: Record<string, any>,
  ): SourceFile => ({
    kind,
    id,
    document,
    relative: ({
      model_driver: `models/${id}.model.json`,
      provider_rules: `providers/${id}.provider.json`,
      known_provider: `known-providers/${id}.known-provider.json`,
      provider_pricing: `pricing/${id}.pricing.json`,
    } as Record<string, string>)[kind],
  });
  const groups = [[PRICE_A, "target"], [PRICE_B, "sibling"], [
    PRICE_C,
    "other",
  ]];
  const files: SourceFile[] = [file("model_driver", PRICE_DRIVER, {
    format: "buckyos.aicc.model-driver-catalog",
    schema_version: 2,
    schema_revision: 1,
    model_driver_id: PRICE_DRIVER,
    models: groups.map(([id]) => ({
      id,
      api_types: ["llm", "vision.ocr"],
      capabilities: { streaming: true, vision: true },
      llm: {
        spec: `${id}-spec`,
        effort: "native",
        default_effort: "native",
        supported_efforts: ["native"],
        stability: "stable",
        weight: 1,
      },
    })),
    specs: groups.map(([id]) => ({ id: `${id}-spec`, direct_only: true })),
    price_groups: groups.map(([model, id]) => ({
      id,
      base: { model, dimension: "input_token" },
    })),
    relative_pricing: groups.map(([id, group]) => ({
      id,
      group,
      input_token: 1,
      output_token: 1,
    })),
  })];
  const endpoint = `${root}/mock/pricing/v1`;
  for (const profile of [PRICE_PROVIDER, PRICE_OTHER]) {
    const ids = profile === PRICE_PROVIDER ? [PRICE_A, PRICE_B] : [PRICE_C];
    files.push(
      file("provider_rules", profile, {
        format: "buckyos.aicc.provider-rules-catalog",
        schema_version: 1,
        schema_revision: 2,
        provider_profile_id: profile,
        static_inventory_models: ids,
        model_driver_overrides: Object.fromEntries(
          ids.map((id) => [id, `${PRICE_DRIVER}/${id}`]),
        ),
        models: ids.map((id) => ({
          id,
          operations: {
            llm: "responses.create",
            "vision.ocr": mode === "background"
              ? "responses.background"
              : "responses.create",
          },
        })),
      }),
      file("known_provider", profile, {
        format: "buckyos.aicc.known-provider-catalog",
        schema_version: 1,
        schema_revision: 2,
        catalog_id: profile,
        providers: [{
          provider_profile_id: profile,
          display_name: profile,
          base_url: endpoint,
          protocol_adapter_id: "openai-responses",
          discovery_behavior_id: "catalog-only",
          provider_rules_id: profile,
          credential: { kind: "bearer" },
          connection: {
            region: { mode: "unsupported" },
            workspace: { mode: "unsupported" },
            account: { mode: "unsupported" },
          },
        }],
      }),
    );
    const entry = (group: string, value: number) => ({
      model_driver: PRICE_DRIVER,
      group,
      base_urls: [endpoint],
      values: { [PRICE_CURRENCY]: value },
      source_url: `${root}/mock/pricing-source`,
      verified_at: "2026-12-11",
    });
    if (profile === PRICE_PROVIDER && phase === "no-file") continue;
    const entries = profile === PRICE_OTHER ? [entry("other", .04)] : [
      entry(
        "target",
        phase === "zero"
          ? 0
          : phase === "negative"
          ? -.01
          : ["entry-v2", "file-v2"].includes(phase)
          ? .02
          : .01,
      ),
      entry("sibling", phase === "file-v2" ? .06 : .03),
    ];
    if (profile === PRICE_PROVIDER) {
      if (phase.startsWith("fallback-")) {
        entries.splice(1, 0, entry("target", .07));
      }
      if (["no-entry", "fallback-v2"].includes(phase)) entries.shift();
      if (phase === "url-mismatch") {
        entries[0].base_urls = [`${root}/mock/pricing/other`];
      }
      if (phase === "http") {
        entries[0].base_urls = [endpoint.replace(/^https:/, "http:")];
      }
    }
    files.push(file("provider_pricing", profile, {
      format: "buckyos.aicc.provider-pricing-catalog",
      schema_version: 1,
      provider_profile_id: profile,
      pricing_basis: entries,
    }));
  }
  return files;
}
