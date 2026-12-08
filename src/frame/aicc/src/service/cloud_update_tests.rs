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
        if let Some(version) = version {
            assert!(state
                .models
                .exact_model("upstream/cloudtest-802-a@cloudtest-802-main-instance")
                .is_some());
            let call = lowered_embedding(&next, &url).unwrap();
            let wire = codecs
                .encode(
                    &call.protocol_adapter_id,
                    &call.operation,
                    call.api_type,
                    &call.input,
                    &call.context,
                )
                .unwrap();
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
            assert!(state
                .models
                .exact_model("upstream/cloudtest-802-a@cloudtest-802-main-instance")
                .is_none());
            assert!(lowered_embedding(&next, &url).is_err());
        }
    }
    prepared.backend.shutdown().await;
}

fn lowered_embedding(
    catalog: &CatalogSnapshot,
    url: &str,
) -> Result<crate::call::ResolvedProviderCall, crate::error::CallLoweringError> {
    use crate::call::{CallResolver, ProviderCallTarget};
    use crate::protocol::{CodecLimits, ProtocolClientSet, ResolvedCredential};
    let request = buckyos_api::AiccCall::EmbeddingText(serde_json::from_value(json!({
        "exact_model":"upstream/cloudtest-802-a@cloudtest-802-main-instance", "items":[{"type":"text","id":"a","text":"unchanged cloud probe"}]
    })).unwrap());
    let target = ProviderCallTarget {
        provider_rules_id: Some("cloudtest-802-main".into()),
        protocol_clients: ProtocolClientSet {
            default: "openai-embeddings".into(),
            extras: vec!["aicc-krpc".into()],
        },
        state_namespace: None,
        use_server_defaults: false,
        base_url: url.into(),
        client_base_urls: BTreeMap::new(),
        operation_base_urls: BTreeMap::new(),
        credential: ResolvedCredential::bearer("secret://cloud-test", "mock-cloud-key").unwrap(),
        credential_reference: "secret://cloud-test".into(),
        credential_header_name: None,
        limits: CodecLimits {
            request_timeout: Duration::from_secs(10),
            max_request_bytes: 1_048_576,
            max_response_bytes: 1_048_576,
        },
        pricing: None,
        match_dimensions: BTreeMap::new(),
        upstream_model_id: None,
        video_contract: None,
        video_facts: crate::video::VideoMaterialFacts::new(),
    };
    let mut decision = embedding_decision("upstream/cloudtest-802-a@cloudtest-802-main-instance");
    if catalog
        .provider_rules("cloudtest-802-main")
        .unwrap()
        .models
        .iter()
        .any(|rule| {
            rule.id == "upstream/cloudtest-802-a"
                && rule.protocol_adapter_id.as_deref() == Some("aicc-krpc")
        })
    {
        decision.selected.protocol_adapter_id = "aicc-krpc".into();
        decision.selected.operation = "embedding.text".into();
        decision.selected.model_uid = "cloudtest-802:upstream/cloudtest-802-a:aicc-krpc".into();
    }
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
