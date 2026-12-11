//! Validates the *generated* cloud-test fixtures with the production consumer.
//! Run export-fixtures first; this is ignored in normal unit runs because it
//! needs the TypeScript generator's output. No credentials or network required.
use super::*;
use crate::catalog::{CatalogBuildOptions, CatalogKind, CurrentCatalogFile};

#[test]
#[ignore = "requires AICC_CLOUD_FIXTURE_BUNDLE from test/aicc_test/mock-cloud-test export-fixtures"]
fn cloud_update_generated_catalogs() {
    let path = std::env::var("AICC_CLOUD_FIXTURE_BUNDLE").expect("fixture bundle path");
    let input: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let base = input["base"].as_array().unwrap();
    let _builtin = CatalogSnapshot::from_current_files(
        1,
        base.iter().map(current_file).collect::<Vec<_>>(),
        &CatalogBuildOptions::default(),
    )
    .unwrap();
    let codecs = builtin_provider_codecs().unwrap();
    if let Ok(out) = std::env::var("AICC_CLOUD_REGISTRY_OUTPUT") {
        let response = protocol_adapter_response(&codecs);
        std::fs::write(out, serde_json::to_vec_pretty(&response).unwrap()).unwrap();
    }
    let mut failures = Vec::new();
    for group in ["phases", "cells"] {
        for entry in input[group].as_array().unwrap() {
            let files = base
                .iter()
                .chain(entry["files"].as_array().unwrap())
                .map(current_file)
                .collect::<Vec<_>>();
            let result =
                CatalogSnapshot::from_current_files(2, files, &CatalogBuildOptions::default());
            let rejected = entry["rejected"].as_bool().unwrap_or(false);
            if result.is_err() != rejected {
                failures.push(format!(
                    "{group}/{} expected rejected={rejected}: {:?}",
                    entry["name"],
                    result.err()
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "generated cloud fixtures are invalid:\n{}",
        failures.join("\n")
    );
}

fn current_file(value: &Value) -> CurrentCatalogFile {
    CurrentCatalogFile {
        kind: CatalogKind::from_feed_kind(value["kind"].as_str().unwrap()).unwrap(),
        contents: serde_json::to_vec(&value["document"]).unwrap(),
    }
}

#[tokio::test]
#[ignore = "requires generated bundle and running MockProvider; see cloud_update/README.md"]
async fn cloud_update_embedding_calls() {
    use crate::protocol::{HttpTransport, HttpTransportConfig, ProtocolExecution};
    use crate::runtime::{ConvergenceTrigger, RuntimeFactory};
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("AICC_CLOUD_FIXTURE_BUNDLE").unwrap()).unwrap(),
    )
    .unwrap();
    let base = input["base"].as_array().unwrap();
    let catalog = |name: &str, generation| {
        let phase = input["phases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["name"] == name)
            .unwrap();
        Arc::new(
            CatalogSnapshot::from_current_files(
                generation,
                base.iter()
                    .chain(phase["files"].as_array().unwrap())
                    .map(current_file)
                    .collect::<Vec<_>>(),
                &CatalogBuildOptions::default(),
            )
            .unwrap(),
        )
    };
    let first = catalog("baseline", 1);
    let url = first
        .known_provider("cloudtest-802-main")
        .unwrap()
        .base_url
        .clone();
    let settings = Arc::new(serde_json::from_value(json!({"providers":[{
        "provider_instance_name":"cloudtest-802-main-instance", "provider_type":"cloud_api",
        "provider_profile_id":"cloudtest-802-main", "base_url":url,
        "credentials":{"api_token":{"inline_secret":"mock-cloud-key"}},"enabled":true,"auto_sync_models":false
    }]})).unwrap());
    let storage = Arc::new(
        AiccStorage::open("sqlite::memory:", buckyos_api::RdbBackend::Sqlite)
            .await
            .unwrap(),
    );
    let factory = settings_runtime::ServiceRuntimeFactory::new(
        storage,
        Arc::new(events::AiccEventLog::default()),
    );
    let prepared = factory.prepare(settings, first.clone(), 1).await.unwrap();
    let codecs = builtin_provider_codecs().unwrap();
    let transport = HttpTransport::new(HttpTransportConfig::default()).unwrap();
    for (index, (phase, version)) in [
        ("baseline", Some(1)),
        ("rules-v2", Some(2)),
        ("family-openai", Some(1)),
        ("family-aicc", Some(2)),
        ("family-rule", Some(1)),
        ("identity-v1", Some(1)),
        ("identity-v2", Some(1)),
        ("identity-none", None),
        ("no-model", None),
        ("baseline", Some(1)),
    ]
    .into_iter()
    .enumerate()
    {
        let next = catalog(phase, index as u64 + 2);
        let state = prepared
            .backend
            .converge(
                next.clone(),
                index as u64 + 2,
                ConvergenceTrigger::MetadataRefresh,
            )
            .await
            .unwrap();
        let exact = if phase.starts_with("identity-") {
            "cloudtest-802-tag@cloudtest-802-main-instance"
        } else {
            "upstream/cloudtest-802-a@cloudtest-802-main-instance"
        };
        if let Some(version) = version {
            assert!(state.models.exact_model(exact).is_some());
            let call = lowered_embedding(&state, exact).await.unwrap();
            let wire = codecs
                .encode(
                    &call.protocol_adapter_id,
                    &call.operation,
                    call.api_type,
                    &call.input,
                    &call.context,
                )
                .unwrap();
            if phase.starts_with("identity-") {
                let crate::protocol::HttpBody::Json(body) = &wire.body else {
                    panic!("embedding body must be JSON")
                };
                assert_eq!(body["model"], "cloudtest-802:tag");
                assert_eq!(
                    call.context.state_coordinate.origin_model,
                    if phase == "identity-v2" {
                        "cloudtest-802-b"
                    } else {
                        "upstream/cloudtest-802-a"
                    }
                );
            }
            let response = transport.send(wire).await.unwrap();
            let ProtocolExecution::Immediate(output) = codecs
                .decode_with_input(
                    &call.protocol_adapter_id,
                    &call.operation,
                    call.api_type,
                    response,
                    &call.input,
                )
                .await
                .unwrap()
            else {
                panic!("embedding must complete immediately")
            };
            fn vector(v: &Value) -> Option<i64> {
                if let Some(value) = v
                    .get("embedding")
                    .and_then(Value::as_array)
                    .and_then(|a| a.first())
                    .and_then(Value::as_f64)
                {
                    return Some(value as i64);
                }
                match v {
                    Value::Object(map) => map.values().find_map(vector),
                    Value::Array(values) => values.iter().find_map(vector),
                    _ => None,
                }
            }
            assert_eq!(
                vector(&output.value),
                Some(version),
                "phase {phase}: {:?}",
                output.value
            );
        } else {
            assert!(state.models.exact_model(exact).is_none());
        }
    }
    prepared.backend.shutdown().await;
}

async fn lowered_embedding(
    state: &crate::runtime::RuntimePreparedState,
    exact: &str,
) -> Result<crate::call::ResolvedProviderCall, crate::error::CallLoweringError> {
    use crate::call::{CallResolver, ProviderCallTarget};
    use crate::protocol::{BindingRef, CodecLimits};
    let catalog = state.catalog.as_ref();
    let model = state.models.exact_model(exact).unwrap();
    let provider = state.providers.get("cloudtest-802-main-instance").unwrap();
    let binding = BindingRef::parse(
        model.operations.get("embedding.text").unwrap(),
        &model.identity.protocol_adapter_id,
    );
    let credential = provider
        .resolve_client_credential(&binding.protocol_adapter_id)
        .await
        .unwrap();
    let mut decision = embedding_decision(exact);
    decision.selected.protocol_adapter_id = binding.protocol_adapter_id;
    decision.selected.operation = binding.operation_id;
    decision.selected.model_uid = model.model_uid.to_string();
    decision.selected.model_driver_id = model.identity.model_driver_id.clone();
    decision.selected.origin_model_id = model.identity.origin_model_id.clone();
    decision.selected.provider_model_id = model.identity.provider_model_id.clone();
    decision.selected.inventory_revision = model.inventory_revision.clone();
    let request = buckyos_api::AiccCall::EmbeddingText(
        serde_json::from_value(json!({
            "exact_model":exact, "items":[{"type":"text","id":"a","text":"unchanged cloud probe"}]
        }))
        .unwrap(),
    );
    let target = ProviderCallTarget {
        provider_rules_id: provider.config.provider_rules_id.clone(),
        protocol_clients: provider.profile.protocol_clients(),
        state_namespace: provider.profile.state_namespace.clone(),
        use_server_defaults: false,
        base_url: provider.config.base_url.clone(),
        client_base_urls: provider
            .profile
            .client_base_urls(&provider.config.base_url)
            .unwrap(),
        operation_base_urls: provider.config.operation_base_urls.clone(),
        credential,
        credential_reference: provider.config.credential.reference.clone(),
        credential_header_name: provider
            .profile
            .credential_for_client(
                &decision.selected.protocol_adapter_id,
                provider.config.credential_kind,
                builtin_provider_codecs().unwrap().as_ref(),
            )
            .unwrap()
            .header_name,
        limits: CodecLimits {
            request_timeout: Duration::from_secs(10),
            max_request_bytes: 1_048_576,
            max_response_bytes: 1_048_576,
        },
        pricing: None,
        match_dimensions: BTreeMap::new(),
        upstream_model_id: provider
            .inventory
            .models
            .iter()
            .find(|m| m.provider_model_id == model.identity.provider_model_id)
            .and_then(|m| m.upstream_model_id.clone()),
        video_contract: None,
        video_facts: crate::video::VideoMaterialFacts::new(),
    };
    CallResolver::new(catalog, builtin_provider_codecs().unwrap().as_ref())
        .lower(&decision, &request, target)
}

use crate::routing::{
    RouteDecision, RouteModelKind, RoutingTrace, ScoreBreakdown, SelectedRoute,
    UserFacingRouteSummary,
};
fn embedding_decision(exact_model: &str) -> RouteDecision {
    let selected = SelectedRoute {
        exact_model: exact_model.into(),
        model_uid: "cloudtest-802:upstream/cloudtest-802-a:openai-embeddings".into(),
        provider_instance_name: "cloudtest-802-main-instance".into(),
        provider_profile_id: "cloudtest-802-main".into(),
        protocol_adapter_id: "openai-embeddings".into(),
        model_driver_id: "cloudtest-802".into(),
        origin_model_id: "upstream/cloudtest-802-a".into(),
        provider_model_id: "upstream/cloudtest-802-a".into(),
        operation: "embeddings.create".into(),
        inventory_revision: "inventory-3".into(),
        enabled_capabilities: Vec::new(),
        disabled_capabilities: Vec::new(),
        input_limits: BTreeMap::new(),
        input_mime_types: BTreeMap::new(),
        estimated_cost: Some(buckyos_api::Money::new(0.01, "USD")),
        final_score: 1.0,
    };
    RouteDecision {
        selected,
        trace: RoutingTrace {
            trace_id: "trace-1".into(),
            request_id: "request-1".into(),
            api_type: "embedding.text".into(),
            requested_model: exact_model.into(),
            requested_model_type: RouteModelKind::Exact,
            resolved_logical_path: None,
            selected_exact_model: exact_model.into(),
            selected_provider_instance_name: "cloudtest-802-main-instance".into(),
            candidate_count_before_filter: 1,
            candidate_count_after_filter: 1,
            filtered_candidates: Vec::new(),
            ranked_candidates: Vec::new(),
            usecase: None,
            fallback: None,
            scheduler_profile: "balanced".into(),
            score_breakdown: ScoreBreakdown {
                quality: 0.0,
                preference: 0.0,
                cache: 0.0,
                local: 0.0,
                final_score: 1.0,
            },
            estimated_cost: Some(buckyos_api::Money::new(0.01, "USD")),
            warnings: Vec::new(),
            logical_item_sources: Vec::new(),
            logical_admission: Vec::new(),
            logical_expansion: Vec::new(),
            disabled_capabilities: Vec::new(),
            user_summary: UserFacingRouteSummary {
                display_name: "upstream/cloudtest-802-a".into(),
                model_family: "cloudtest-802".into(),
                provider_origin: "cloudtest-802".into(),
                reason_short: "selected".into(),
                was_fallback: false,
                was_failover: false,
            },
        },
    }
}

#[tokio::test]
#[ignore = "requires exported pricing fixtures and local HTTP Mock"]
async fn cloud_update_pricing_runtime() {
    use crate::execution::PinnedPricingSnapshot;
    use crate::runtime::{ConvergenceTrigger, RuntimeFactory};
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("AICC_CLOUD_FIXTURE_BUNDLE").unwrap()).unwrap(),
    )
    .unwrap();
    let make = |phase: &str, seq| {
        let entry = input["cells"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == format!("pricing.{phase}"))
            .unwrap();
        Arc::new(
            CatalogSnapshot::from_current_files(
                seq,
                input["base"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .chain(entry["files"].as_array().unwrap())
                    .map(current_file)
                    .collect::<Vec<_>>(),
                &CatalogBuildOptions::default(),
            )
            .unwrap(),
        )
    };
    let first = make("v1", 1);
    let profile = "cloudtest-802-pricing";
    let provider_name = "cloudtest-802-pricing-instance";
    let model = "cloudtest-802-price-a";
    let url = first.known_provider(profile).unwrap().base_url.clone();
    assert!(url.starts_with("https://"));
    let settings = Arc::new(serde_json::from_value(json!({"providers":[{
        "provider_instance_name":provider_name,"provider_type":"cloud_api", "provider_profile_id":profile,
        "base_url":url,"credentials":{"api_token":{"inline_secret":"mock-cloud-key"}},"enabled":true,"auto_sync_models":false
    }]})).unwrap());
    let storage = Arc::new(
        AiccStorage::open("sqlite::memory:", buckyos_api::RdbBackend::Sqlite)
            .await
            .unwrap(),
    );
    let factory = settings_runtime::ServiceRuntimeFactory::new(
        storage,
        Arc::new(events::AiccEventLog::default()),
    );
    let prepared = factory.prepare(settings, first, 1).await.unwrap();
    let response = reqwest::Client::new()
        .post(format!(
            "{}/responses",
            url.replacen("https://", "http://", 1)
        ))
        .bearer_auth("mock-cloud-key")
        .json(&json!({"model":model,"input":"fixed pricing probe"}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let payload: Value = response.json().await.unwrap();
    let usage: buckyos_api::AiUsage = serde_json::from_value(payload["usage"].clone()).unwrap();
    assert_eq!(usage.input_tokens, Some(1_000_000));
    let mut pinned_v1: Option<PinnedPricingSnapshot> = None;
    for (index, (phase, amount)) in [
        ("v1", Some(0.01)),
        ("entry-v2", Some(0.02)),
        ("file-v2", Some(0.02)),
        ("no-entry", None),
        ("no-file", None),
        ("url-mismatch", None),
        ("fallback-v1", Some(0.01)),
        ("fallback-v2", Some(0.07)),
        ("zero", Some(0.0)),
        ("v1", Some(0.01)),
    ]
    .into_iter()
    .enumerate()
    {
        let next = make(phase, index as u64 + 2);
        let state = prepared
            .backend
            .converge(next, index as u64 + 2, ConvergenceTrigger::MetadataRefresh)
            .await
            .unwrap();
        let provider = state.providers.get(provider_name).unwrap();
        assert!(state
            .models
            .exact_model(&format!("{model}@{provider_name}"))
            .is_some());
        let pricing = provider
            .inventory
            .models
            .iter()
            .find(|m| m.provider_model_id == model)
            .unwrap()
            .pricing
            .as_ref();
        if let Some(expected) = amount {
            let pricing = pricing.expect(phase);
            assert_eq!(
                pricing.source,
                crate::provider::PricingSource::ProviderBasis
            );
            assert_eq!(pricing.basis.as_ref().unwrap().value, expected);
            let pinned = PinnedPricingSnapshot::from_pricing(
                &pricing.value,
                None,
                std::time::SystemTime::now(),
            )
            .unwrap()
            .unwrap();
            let cost = pinned.completion_cost(&usage).unwrap();
            assert_eq!(cost.currency, "XTS");
            assert!((cost.amount - expected).abs() < 1e-10, "{phase}");
            if pinned_v1.is_none() {
                pinned_v1 =
                    Some(serde_json::from_value(serde_json::to_value(pinned).unwrap()).unwrap());
            }
        } else {
            assert!(pricing.is_none(), "{phase}: missing price became free");
        }
        assert!(
            (pinned_v1
                .as_ref()
                .unwrap()
                .completion_cost(&usage)
                .unwrap()
                .amount
                - 0.01)
                .abs()
                < 1e-10
        );
        let sibling = provider
            .inventory
            .models
            .iter()
            .find(|m| m.provider_model_id == "cloudtest-802-price-b")
            .unwrap();
        assert_eq!(sibling.pricing.is_some(), phase != "no-file");
        if let Some(pricing) = &sibling.pricing {
            assert_eq!(
                pricing.basis.as_ref().unwrap().value,
                if phase == "file-v2" { 0.06 } else { 0.03 }
            );
        }
    }
    prepared.backend.shutdown().await;
}
