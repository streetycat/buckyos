import { type Cell } from "./catalog.ts";
import { mutations, providerCells } from "./fixtures.ts";
import { check } from "./core.ts";
import { pricingMutations } from "./pricing_fixtures.ts";

export function selectCases(all: Cell[], options: {
  suite: "smoke" | "full";
  case?: string;
  adapter?: string;
}) {
  const match = (id: string) =>
    !options.case || id === options.case ||
    id.startsWith(`${options.case}.`);
  const adapters = all.filter((c) =>
    !options.adapter || c.adapter === options.adapter
  );
  const representatives = adapters.filter((c, i, list) =>
    list.findIndex((x) => x.adapter === c.adapter) === i
  );
  const protocol =
    (options.suite === "smoke" && !options.case ? representatives : adapters)
      .filter((c) => match(`protocol.${c.id}`));
  const lifecycle = representatives.map((c) =>
    adapters.find((x) => x.adapter === c.adapter && x.mode === "immediate") ?? c
  ).filter((c) => match(`lifecycle.${c.adapter}`));
  const providers = providerCells(all).filter((c) =>
    (!options.adapter || c.adapter === options.adapter) &&
    match(`provider.${c.profile}.${c.adapter}.${c.api}`)
  );
  const inflight = ["stream", "background"].map((mode) => {
    const cell = all.find((c) =>
      c.mode === mode && c.driver === "openai" &&
      (mode !== "stream" || c.api === "llm")
    );
    check(cell, `No ${mode} inflight fixture`);
    return cell;
  }).filter((c) =>
    (!options.adapter || c.adapter === options.adapter) &&
    match(`inflight.${c.mode}`)
  );
  const changes = mutations.filter(() =>
    !options.adapter || options.adapter === "openai-embeddings"
  )
    .flatMap((mutation) =>
      (options.suite === "full"
        ? ["hot", "disabled", "uncreated"] as const
        : ["hot"] as const)
        .map((cohort) => ({ mutation, cohort, id: `${mutation.id}.${cohort}` }))
    )
    .filter((m) => match(m.id));
  const extra = ["source-fallback", "ingress.openai", "identity.upstream-model"]
    .filter((id) => !options.adapter && match(id));
  const pricing = pricingMutations.flatMap((mutation) =>
    (options.suite === "full"
      ? ["hot", "disabled", "uncreated"] as const
      : ["hot"] as const)
      .map((cohort) => ({
        mutation,
        cohort,
        id: `pricing.${mutation.id}.${cohort}`,
      }))
  )
    .filter((item) =>
      (!options.adapter || options.adapter === "openai-responses") &&
      match(item.id)
    );
  const pricingExtras = [
    "pricing.credit-override",
    "pricing.inflight.stream",
    "pricing.inflight.background",
  ]
    .filter((id) =>
      (!options.adapter || options.adapter === "openai-responses") && match(id)
    );
  return {
    protocol,
    lifecycle,
    providers,
    inflight,
    changes,
    extra,
    pricing,
    pricingExtras,
    ids: [
      "coverage.registry",
      ...protocol.map((c) => `protocol.${c.id}`),
      ...lifecycle.map((c) => `lifecycle.${c.adapter}`),
      ...providers.map((c) => `provider.${c.profile}.${c.adapter}.${c.api}`),
      ...inflight.map((c) => `inflight.${c.mode}`),
      ...extra,
      ...changes.map((m) => m.id),
      ...pricing.map((item) => item.id),
      ...pricingExtras,
    ],
  };
}
