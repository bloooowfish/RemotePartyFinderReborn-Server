use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use chrono::{TimeDelta, Utc};
use serde_json::json;
use warp::http::StatusCode;

use super::*;
use crate::fflogs::{EncounterParse, PhaseProgress, ZoneCache};
use crate::web::ingest_guard::{issue_capability_token, CapabilityClaims, CapabilityScope};
use crate::web::routes::router;
use crate::web::test_support::{signed_ingest_headers_with_body, state_with_signature_required};

fn fast_failing_mongo_state_uri() -> &'static str {
    "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=50&connectTimeoutMS=50"
}

async fn fast_failing_signed_state() -> Arc<State> {
    let config: crate::config::Config = toml::from_str(&format!(
        r#"
[web]
host = "127.0.0.1:0"
ingest_require_signature = true
ingest_shared_secret = "test-shared-secret"
ingest_require_capabilities_for_protected_endpoints = true
ingest_capability_secret = "test-capability-secret"

[mongo]
url = "{}"
"#,
        fast_failing_mongo_state_uri()
    ))
    .expect("test config should parse");
    let mongo = mongodb::Client::with_uri_str(&config.mongo.url)
        .await
        .expect("fast-failing mongo client should construct");
    State::from_config(Arc::new(config), mongo).expect("state should construct")
}

fn plugin_capability_header(state: &State, client_id: &str, scope: CapabilityScope) -> String {
    let now = Utc::now().timestamp();
    issue_capability_token(
        &state.ingest_security.capability_secret,
        &CapabilityClaims::new(client_id.to_string(), scope, None, now, now + 300),
    )
    .expect("capability token should issue")
}

fn sample_player(content_id: u64, name: &str, home_world: u16) -> Player {
    Player {
        content_id,
        name: name.to_string(),
        home_world,
        current_world: home_world,
        last_seen: Utc::now(),
        seen_count: 1,
        account_id: "-1".to_string(),
    }
}

fn sample_zone_cache(
    fetched_at: DateTime<Utc>,
    percentile: f32,
    boss_percentage: Option<f32>,
    clear_count: Option<u32>,
    hidden: bool,
    encounter_id: u32,
) -> ZoneCache {
    ZoneCache {
        fetched_at,
        fflogs_fetched_at: Some(fetched_at),
        tomestone_fetched_at: Some(fetched_at),
        estimated: false,
        matched_server: Some("Adamantoise".to_string()),
        source_kind: Some("fflogs_api".to_string()),
        hidden,
        fflogs_hidden: hidden,
        encounters: HashMap::from([(
            encounter_id.to_string(),
            EncounterParse {
                percentile,
                job_id: 19,
                boss_percentage,
                clear_count,
                phase_progress: Vec::new(),
                tomestone_fetched_at: Some(fetched_at),
            },
        )]),
    }
}

#[tokio::test]
async fn plugin_enrichment_routes_enforce_plugin_enrichment_capability() {
    let state = fast_failing_signed_state().await;
    let route = router(Arc::clone(&state));

    for (path, body) in [
        ("/api/plugin/listings-enrichment", r#"{"items":[]}"#),
        (
            "/api/plugin/party-enrichment",
            r#"{"listing_id":1,"raw_duty":1010,"anchor_world":73,"member_content_ids":[]}"#,
        ),
    ] {
        // 1. Missing capability header -> 401/403 rejected
        let headers = signed_ingest_headers_with_body(
            "test-shared-secret",
            "plugin-client",
            &format!("no-cap-{path}"),
            "POST",
            path,
            "test.local",
            body.as_bytes(),
        );
        let mut req = warp::test::request()
            .method("POST")
            .path(path)
            .header("content-type", "application/json")
            .body(body);
        for (name, value) in headers.iter() {
            req = req.header(name.as_str(), value.to_str().unwrap());
        }
        let resp = req.reply(&route).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // 2. Wrong capability scope (e.g. FflogsJobs) -> 403 Forbidden
        let wrong_cap = plugin_capability_header(&state, "plugin-client", CapabilityScope::FflogsJobs);
        let headers_wrong = signed_ingest_headers_with_body(
            "test-shared-secret",
            "plugin-client",
            &format!("wrong-cap-{path}"),
            "POST",
            path,
            "test.local",
            body.as_bytes(),
        );
        let mut req_wrong = warp::test::request()
            .method("POST")
            .path(path)
            .header("content-type", "application/json")
            .header("x-rpf-capability", &wrong_cap)
            .body(body);
        for (name, value) in headers_wrong.iter() {
            req_wrong = req_wrong.header(name.as_str(), value.to_str().unwrap());
        }
        let resp_wrong = req_wrong.reply(&route).await;
        assert_eq!(resp_wrong.status(), StatusCode::FORBIDDEN);

        // 3. Valid PluginEnrichment capability -> 200 OK
        let valid_cap =
            plugin_capability_header(&state, "plugin-client", CapabilityScope::PluginEnrichment);
        let headers_ok = signed_ingest_headers_with_body(
            "test-shared-secret",
            "plugin-client",
            &format!("valid-cap-{path}"),
            "POST",
            path,
            "test.local",
            body.as_bytes(),
        );
        let mut req_ok = warp::test::request()
            .method("POST")
            .path(path)
            .header("content-type", "application/json")
            .header("x-rpf-capability", &valid_cap)
            .body(body);
        for (name, value) in headers_ok.iter() {
            req_ok = req_ok.header(name.as_str(), value.to_str().unwrap());
        }
        let resp_ok = req_ok.reply(&route).await;
        assert_eq!(resp_ok.status(), StatusCode::OK);
    }
}

#[tokio::test]
async fn plugin_enrichment_routes_reject_oversized_item_and_member_counts_with_413() {
    let state = fast_failing_signed_state().await;
    let route = router(Arc::clone(&state));
    let cap = plugin_capability_header(&state, "plugin-client", CapabilityScope::PluginEnrichment);

    let too_many_items = (1..=61_u64)
        .map(|i| json!({ "listing_id": i, "raw_duty": 1010, "leader_content_id": i, "leader_name": "A", "leader_home_world": 73 }))
        .collect::<Vec<_>>();
    let listings_body = serde_json::to_vec(&json!({ "items": too_many_items })).unwrap();
    let listings_headers = signed_ingest_headers_with_body(
        "test-shared-secret",
        "plugin-client",
        "too-many-items",
        "POST",
        "/api/plugin/listings-enrichment",
        "test.local",
        &listings_body,
    );
    let mut listings_req = warp::test::request()
        .method("POST")
        .path("/api/plugin/listings-enrichment")
        .header("content-type", "application/json")
        .header("x-rpf-capability", &cap)
        .body(&listings_body[..]);
    for (name, value) in listings_headers.iter() {
        listings_req = listings_req.header(name.as_str(), value.to_str().unwrap());
    }
    let listings_resp = listings_req.reply(&route).await;
    assert_eq!(listings_resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let too_many_members: Vec<u64> = (1..=49).collect();
    let party_body = serde_json::to_vec(&json!({
        "listing_id": 1,
        "raw_duty": 1010,
        "anchor_world": 73,
        "member_content_ids": too_many_members
    }))
    .unwrap();
    let party_headers = signed_ingest_headers_with_body(
        "test-shared-secret",
        "plugin-client",
        "too-many-members",
        "POST",
        "/api/plugin/party-enrichment",
        "test.local",
        &party_body,
    );
    let mut party_req = warp::test::request()
        .method("POST")
        .path("/api/plugin/party-enrichment")
        .header("content-type", "application/json")
        .header("x-rpf-capability", &cap)
        .body(&party_body[..]);
    for (name, value) in party_headers.iter() {
        party_req = party_req.header(name.as_str(), value.to_str().unwrap());
    }
    let party_resp = party_req.reply(&route).await;
    assert_eq!(party_resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn listings_enrichment_is_read_only_and_creates_zero_leases() {
    let state = fast_failing_signed_state().await;
    let route = router(Arc::clone(&state));
    let cap = plugin_capability_header(&state, "plugin-client", CapabilityScope::PluginEnrichment);

    let body = serde_json::to_vec(&json!({
        "items": [
            {
                "listing_id": 1001,
                "raw_duty": 1010,
                "leader_content_id": 5001,
                "leader_name": "Leader One",
                "leader_home_world": 73
            },
            {
                "listing_id": 1002,
                "raw_duty": 55,
                "leader_content_id": 5002,
                "leader_name": "Non HighEnd",
                "leader_home_world": 73
            },
            {
                "listing_id": 1003,
                "raw_duty": 1010,
                "leader_content_id": 0,
                "leader_name": "No Leader Id",
                "leader_home_world": 73
            }
        ]
    }))
    .unwrap();

    let headers = signed_ingest_headers_with_body(
        "test-shared-secret",
        "plugin-client",
        "listings-ro-1",
        "POST",
        "/api/plugin/listings-enrichment",
        "test.local",
        &body,
    );
    let mut req = warp::test::request()
        .method("POST")
        .path("/api/plugin/listings-enrichment")
        .header("content-type", "application/json")
        .header("x-rpf-capability", &cap)
        .body(&body[..]);
    for (name, value) in headers.iter() {
        req = req.header(name.as_str(), value.to_str().unwrap());
    }

    let resp = req.reply(&route).await;
    assert_eq!(resp.status(), StatusCode::OK);

    let json: serde_json::Value = serde_json::from_slice(resp.body()).unwrap();
    let results = json["results"].as_array().unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["listing_id"], 1001);
    assert_eq!(results[0]["cached_member_count"], 0);

    assert!(state.fflogs_job_leases.read().await.is_empty());
    assert!(state.tomestone_job_leases.read().await.is_empty());
    assert!(state.plugin_priority_content_ids.read().await.is_empty());
    assert_eq!(state.fflogs_jobs_dispatched_total.load(Ordering::Relaxed), 0);
    assert_eq!(
        state.tomestone_jobs_dispatched_total.load(Ordering::Relaxed),
        0
    );
}

#[test]
fn build_listings_enrichment_results_computes_leader_parse_progress_and_cached_member_count() {
    let fflogs_info = crate::fflogs::get_fflogs_encounter(1010).expect("1010 should map");
    let difficulty_id = fflogs_info.difficulty_id.unwrap_or(0) as i32;
    let zone_key = crate::fflogs::make_zone_cache_key(fflogs_info.zone_id, difficulty_id);
    let now = Utc::now();

    let item_known = ListingsEnrichmentItem {
        listing_id: 11,
        raw_duty: 1010,
        leader_content_id: 101,
        leader_name: "Leader Known".to_string(),
        leader_home_world: 73,
    };
    let item_unknown_name = ListingsEnrichmentItem {
        listing_id: 12,
        raw_duty: 1010,
        leader_content_id: 101,
        leader_name: "Unknown Member".to_string(),
        leader_home_world: 73,
    };

    let parse_docs = HashMap::from([
        (
            101,
            ParseCacheDoc {
                content_id: 101,
                zones: HashMap::from([(
                    zone_key.clone(),
                    sample_zone_cache(now, 92.5, None, Some(3), false, fflogs_info.encounter_id),
                )]),
            },
        ),
        (
            202,
            ParseCacheDoc {
                content_id: 202,
                zones: HashMap::from([(
                    zone_key,
                    sample_zone_cache(now, -1.0, Some(35.0), None, false, fflogs_info.encounter_id),
                )]),
            },
        ),
    ]);
    let listing_member_ids = HashMap::from([(11, vec![101, 202, 303]), (12, vec![101])]);

    let results = build_listings_enrichment_results(
        &[(&item_known, fflogs_info), (&item_unknown_name, fflogs_info)],
        &parse_docs,
        &listing_member_ids,
    );

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].listing_id, 11);
    assert_eq!(results[0].zone_id, fflogs_info.zone_id);
    assert_eq!(results[0].difficulty_id, difficulty_id);
    assert_eq!(results[0].leader_parse.primary_percentile, Some(92));
    assert_eq!(results[0].leader_progress.final_clear_count, Some(3));
    assert_eq!(results[0].cached_member_count, 2);

    assert_eq!(results[1].listing_id, 12);
    assert_eq!(results[1].leader_parse.primary_percentile, None);
    assert_eq!(results[1].leader_progress.final_clear_count, None);
    assert_eq!(results[1].cached_member_count, 1);
}

#[tokio::test]
async fn party_enrichment_handles_cached_unresolved_self_lease_dedup_and_priority_boost() {
    let mut state = state_with_signature_required().await;
    {
        let mutable = Arc::get_mut(&mut state).unwrap();
        mutable.fflogs_jobs_limit = 1;
        mutable.tomestone_jobs_limit = 8;
    }

    let fflogs_info = crate::fflogs::get_fflogs_encounter(1069).expect("1069 (M5S) should map");
    assert!(fflogs_info.tomestone.is_some());
    let difficulty_id = fflogs_info.difficulty_id.unwrap_or(0) as i32;
    let zone_key = crate::fflogs::make_zone_cache_key(fflogs_info.zone_id, difficulty_id);
    let now = Utc::now();

    // 101: cached in Mongo (not due)
    // 202: missing cache -> will be self-leased for FFLogs (limit 1) and Tomestone
    // 303: missing cache -> via known_members fallback; FFLogs limit 1 reached -> priority boosted, Tomestone self-leased
    // 404: unresolved (no player row and no valid known_members)
    let players = HashMap::from([
        (101, sample_player(101, "Cached Player", 73)),
        (202, sample_player(202, "Self Lease Player", 73)),
    ]);
    let parse_docs = HashMap::from([(
        101,
        ParseCacheDoc {
            content_id: 101,
            zones: HashMap::from([(
                zone_key,
                sample_zone_cache(now, 88.0, None, Some(5), false, fflogs_info.encounter_id),
            )]),
        },
    )]);

    let req = PartyEnrichmentRequest {
        listing_id: 9001,
        raw_duty: 1069,
        anchor_world: 73,
        member_content_ids: vec![0, 101, 202, 101, 303, 404],
        known_members: vec![KnownMemberInput {
            content_id: 303,
            name: "Fallback Member".to_string(),
            home_world: 74,
        }],
        allow_self_lease_fflogs: true,
        allow_self_lease_tomestone: true,
        worker_region: Some("NA".to_string()),
    };
    let unique_ids = dedupe_nonzero_member_ids(&req.member_content_ids);
    assert_eq!(unique_ids, vec![101, 202, 303, 404]);

    let resp = build_party_enrichment_response(
        &state,
        "plugin-client-a",
        &req,
        &unique_ids,
        Some(fflogs_info),
        &players,
        &parse_docs,
        &HashSet::new(),
        &HashSet::new(),
        now,
    )
    .await;

    assert_eq!(resp.retry_after_ms, 2000);
    assert_eq!(resp.members.len(), 4);

    assert_eq!(resp.members[0].content_id, 101);
    assert_eq!(resp.members[0].state, "cached");
    assert_eq!(resp.members[0].parse.primary_percentile, Some(88));
    assert_eq!(resp.members[0].progress.final_clear_count, Some(5));

    assert_eq!(resp.members[1].content_id, 202);
    assert_eq!(resp.members[1].state, "loading");

    assert_eq!(resp.members[2].content_id, 303);
    assert_eq!(resp.members[2].name, "Fallback Member");
    assert_eq!(resp.members[2].home_world, 74);
    assert_eq!(resp.members[2].state, "loading");

    assert_eq!(resp.members[3].content_id, 404);
    assert_eq!(resp.members[3].name, "");
    assert_eq!(resp.members[3].home_world, 0);
    assert_eq!(resp.members[3].state, "unresolved");

    // 202 self-leased FFLogs; 303 hit FFLogs cap=1 so 303 went to plugin_priority_content_ids
    assert_eq!(resp.self_lease_fflogs_jobs.len(), 1);
    assert_eq!(resp.self_lease_fflogs_jobs[0].content_id, 202);
    assert!(!resp.self_lease_fflogs_jobs[0].lease_token.is_empty());

    // Both 202 and 303 self-leased Tomestone (limit 8)
    assert_eq!(resp.self_lease_tomestone_jobs.len(), 2);
    assert_eq!(resp.self_lease_tomestone_jobs[0].content_id, 202);
    assert_eq!(resp.self_lease_tomestone_jobs[1].content_id, 303);

    // Lease entries recorded with dalamud_plugin_worker
    let fflogs_leases = state.fflogs_job_leases.read().await;
    let lease_202 = fflogs_leases
        .get(&normalized_lease_key(202, fflogs_info.zone_id, difficulty_id))
        .expect("202 FFLogs lease must exist");
    assert_eq!(lease_202.processor_kind, "dalamud_plugin_worker");
    assert_eq!(lease_202.client_id, "plugin-client-a");
    drop(fflogs_leases);

    // Priority boost recorded for 303 (~2 min TTL)
    let priority = state.plugin_priority_content_ids.read().await;
    assert!(!priority.contains_key(&202));
    let exp_303 = priority.get(&303).copied().expect("303 must be prioritized");
    assert!(exp_303 > now + TimeDelta::seconds(110));
    assert!(exp_303 <= now + TimeDelta::seconds(121));
    drop(priority);

    // Second request by another client suppresses duplicate self-lease for already-leased 202,
    // while picking up unleased 303; a third request returns 0 self-lease jobs for both.
    let resp_dup = build_party_enrichment_response(
        &state,
        "plugin-client-b",
        &req,
        &unique_ids,
        Some(fflogs_info),
        &players,
        &parse_docs,
        &HashSet::new(),
        &HashSet::new(),
        now + TimeDelta::seconds(5),
    )
    .await;
    assert_eq!(resp_dup.self_lease_fflogs_jobs.len(), 1);
    assert_eq!(resp_dup.self_lease_fflogs_jobs[0].content_id, 303);
    assert!(resp_dup.self_lease_tomestone_jobs.is_empty());
    assert_eq!(resp_dup.members[1].state, "loading");
    assert_eq!(resp_dup.members[2].state, "loading");

    let resp_all_leased = build_party_enrichment_response(
        &state,
        "plugin-client-c",
        &req,
        &unique_ids,
        Some(fflogs_info),
        &players,
        &parse_docs,
        &HashSet::new(),
        &HashSet::new(),
        now + TimeDelta::seconds(10),
    )
    .await;
    assert!(resp_all_leased.self_lease_fflogs_jobs.is_empty());
    assert!(resp_all_leased.self_lease_tomestone_jobs.is_empty());
    assert_eq!(resp_all_leased.members[1].state, "loading");
    assert_eq!(resp_all_leased.members[2].state, "loading");
}

#[tokio::test]
async fn party_enrichment_caps_self_lease_tomestone_jobs_at_8_and_boosts_rest() {
    let mut state = state_with_signature_required().await;
    {
        let mutable = Arc::get_mut(&mut state).unwrap();
        mutable.fflogs_jobs_limit = 20;
        mutable.tomestone_jobs_limit = 20;
    }

    let fflogs_info = crate::fflogs::get_fflogs_encounter(1069).expect("1069 should map");
    let now = Utc::now();
    let member_ids: Vec<u64> = (1..=10).collect();
    let players: HashMap<u64, Player> = member_ids
        .iter()
        .map(|&cid| (cid, sample_player(cid, &format!("Player {cid}"), 73)))
        .collect();

    let req = PartyEnrichmentRequest {
        listing_id: 9002,
        raw_duty: 1069,
        anchor_world: 73,
        member_content_ids: member_ids.clone(),
        known_members: Vec::new(),
        allow_self_lease_fflogs: false,
        allow_self_lease_tomestone: true,
        worker_region: Some("NA".to_string()),
    };

    let resp = build_party_enrichment_response(
        &state,
        "plugin-client-ts",
        &req,
        &member_ids,
        Some(fflogs_info),
        &players,
        &HashMap::new(),
        &HashSet::new(),
        &HashSet::new(),
        now,
    )
    .await;

    assert_eq!(resp.self_lease_fflogs_jobs.len(), 0);
    assert_eq!(resp.self_lease_tomestone_jobs.len(), 8);
    assert!(resp.members.iter().all(|m| m.state == "loading"));

    let priority = state.plugin_priority_content_ids.read().await;
    for cid in &member_ids {
        assert!(priority.contains_key(cid));
    }
}

#[tokio::test]
async fn party_enrichment_respects_final_failures_and_unmapped_duties() {
    let state = state_with_signature_required().await;
    let now = Utc::now();
    let players = HashMap::from([(101, sample_player(101, "Some Player", 73))]);

    // Unmapped duty -> state "none", no leases, no priority boost
    let unmapped_req = PartyEnrichmentRequest {
        listing_id: 9003,
        raw_duty: 55,
        anchor_world: 73,
        member_content_ids: vec![101],
        known_members: Vec::new(),
        allow_self_lease_fflogs: true,
        allow_self_lease_tomestone: true,
        worker_region: None,
    };
    let unmapped_resp = build_party_enrichment_response(
        &state,
        "plugin-client",
        &unmapped_req,
        &[101],
        None,
        &players,
        &HashMap::new(),
        &HashSet::new(),
        &HashSet::new(),
        now,
    )
    .await;
    assert_eq!(unmapped_resp.zone_id, 0);
    assert_eq!(unmapped_resp.members[0].state, "none");
    assert!(unmapped_resp.self_lease_fflogs_jobs.is_empty());
    assert!(unmapped_resp.self_lease_tomestone_jobs.is_empty());

    // Final-failed for both FFLogs and Tomestone -> state "none", no self-lease, no priority boost
    let fflogs_info = crate::fflogs::get_fflogs_encounter(1069).expect("1069 should map");
    let difficulty_id = fflogs_info.difficulty_id.unwrap_or(0) as i32;
    let ff_fail = HashSet::from([(101, fflogs_info.zone_id, difficulty_id)]);
    let ts_fail = HashSet::from([(
        101,
        fflogs_info.zone_id,
        difficulty_id,
        fflogs_info.encounter_id,
    )]);
    let failed_req = PartyEnrichmentRequest {
        listing_id: 9004,
        raw_duty: 1069,
        anchor_world: 73,
        member_content_ids: vec![101],
        known_members: Vec::new(),
        allow_self_lease_fflogs: true,
        allow_self_lease_tomestone: true,
        worker_region: None,
    };
    let failed_resp = build_party_enrichment_response(
        &state,
        "plugin-client",
        &failed_req,
        &[101],
        Some(fflogs_info),
        &players,
        &HashMap::new(),
        &ff_fail,
        &ts_fail,
        now,
    )
    .await;
    assert_eq!(failed_resp.members[0].state, "none");
    assert!(failed_resp.self_lease_fflogs_jobs.is_empty());
    assert!(failed_resp.self_lease_tomestone_jobs.is_empty());
    assert!(state.plugin_priority_content_ids.read().await.is_empty());
}

#[tokio::test]
async fn party_enrichment_marks_empty_zone_cache_with_phase_progress_as_cached() {
    let state = state_with_signature_required().await;
    let fflogs_info = crate::fflogs::get_fflogs_encounter(1006).expect("1006 (FRU) should map");
    let difficulty_id = fflogs_info.difficulty_id.unwrap_or(0) as i32;
    let zone_key = crate::fflogs::make_zone_cache_key(fflogs_info.zone_id, difficulty_id);
    let now = Utc::now();

    let mut zone = sample_zone_cache(now, -1.0, None, None, false, fflogs_info.encounter_id);
    zone.encounters
        .get_mut(&fflogs_info.encounter_id.to_string())
        .unwrap()
        .phase_progress = vec![PhaseProgress {
        phase_key: "p2".to_string(),
        phase_name: "P2".to_string(),
        order: 2,
        boss_percentage: Some(50.0),
        display_text: "P2 50.0%".to_string(),
        source: Some("tomestone_api".to_string()),
    }];

    let players = HashMap::from([(101, sample_player(101, "Ultimate Prog", 73))]);
    let parse_docs = HashMap::from([(
        101,
        ParseCacheDoc {
            content_id: 101,
            zones: HashMap::from([(zone_key, zone)]),
        },
    )]);

    let req = PartyEnrichmentRequest {
        listing_id: 9005,
        raw_duty: 1006,
        anchor_world: 73,
        member_content_ids: vec![101],
        known_members: Vec::new(),
        allow_self_lease_fflogs: false,
        allow_self_lease_tomestone: false,
        worker_region: None,
    };

    let resp = build_party_enrichment_response(
        &state,
        "plugin-client",
        &req,
        &[101],
        Some(fflogs_info),
        &players,
        &parse_docs,
        &HashSet::new(),
        &HashSet::new(),
        now,
    )
    .await;

    assert_eq!(resp.members[0].state, "cached");
    assert_eq!(
        resp.members[0].progress.phase_progress[0].display_text,
        "P2 50.0%"
    );
}
