use std::collections::HashMap;

use super::{
    active_fflogs_fetch_candidates, build_fflogs_result_encounter_map, failure_state_becomes_final,
    fflogs_exact_home_world_only, fflogs_failure_state_clear_filter, fflogs_jobs_limit,
    fflogs_processor_kind, fflogs_worker_region, final_failure_state_blocks_fetch,
    legacy_tomestone_no_data_reset_filter, legacy_tomestone_no_data_reset_update,
    normalized_lease_key, release_valid_abandoned_leases, should_record_failure_state,
    validate_abandoned_leases, zone_cache_from_parse_result, AbandonFflogsLease,
    FflogsWorkerRegion, ParseJob, ParseResult, PendingFflogsFailureState,
    DEFAULT_FFLOGS_PROCESSOR_KIND, FETCH_FAILED_REASON, FFLOGS_JOBS_LIMIT_HEADER,
    FFLOGS_PROCESSOR_KIND_HEADER, FFLOGS_WORKER_REGION_HEADER, RATE_LIMIT_DEFERRED_REASON,
    TOMESTONE_NO_DATA_REASON, UPSTREAM_TRANSIENT_ERROR_REASON,
    WORKER_BATCH_LIMIT_OVERFLOW_REASON, WORKER_CYCLE_ABORTED_REASON,
    WORKER_SHUTDOWN_DEFERRED_REASON,
};
use crate::fflogs::PhaseProgress;
use crate::mongo::ZoneCache;
use chrono::{TimeDelta, Utc};
use warp::http::{HeaderMap, HeaderValue};

#[test]
fn fflogs_job_mode_header_requests_exact_home_world_only() {
    let mut headers = HeaderMap::new();
    assert!(!fflogs_exact_home_world_only(&headers));

    headers.insert(
        super::FFLOGS_JOB_MODE_HEADER,
        HeaderValue::from_static(" exact-only "),
    );
    assert!(fflogs_exact_home_world_only(&headers));

    headers.insert(
        super::FFLOGS_JOB_MODE_HEADER,
        HeaderValue::from_static("candidate-capable"),
    );
    assert!(!fflogs_exact_home_world_only(&headers));
}

#[test]
fn fflogs_processor_kind_defaults_to_docker_worker_and_accepts_explicit_header() {
    let mut headers = HeaderMap::new();
    assert_eq!(
        fflogs_processor_kind(&headers),
        DEFAULT_FFLOGS_PROCESSOR_KIND
    );

    headers.insert(
        FFLOGS_PROCESSOR_KIND_HEADER,
        HeaderValue::from_static(" plugin_fflogs_api "),
    );
    assert_eq!(fflogs_processor_kind(&headers), "plugin_fflogs_api");
}

#[test]
fn fflogs_worker_region_header_accepts_supported_regions() {
    let mut headers = HeaderMap::new();
    assert_eq!(fflogs_worker_region(&headers), None);

    headers.insert(
        FFLOGS_WORKER_REGION_HEADER,
        HeaderValue::from_static(" jp "),
    );
    assert_eq!(fflogs_worker_region(&headers), Some(FflogsWorkerRegion::Jp));

    headers.insert(
        FFLOGS_WORKER_REGION_HEADER,
        HeaderValue::from_static("OC"),
    );
    assert_eq!(fflogs_worker_region(&headers), Some(FflogsWorkerRegion::Oc));
}

#[test]
fn fflogs_worker_region_header_ignores_invalid_values_for_global_compatibility() {
    let mut headers = HeaderMap::new();
    headers.insert(
        FFLOGS_WORKER_REGION_HEADER,
        HeaderValue::from_static("all"),
    );

    assert_eq!(fflogs_worker_region(&headers), None);
}

#[test]
fn fflogs_jobs_limit_header_parses_clamps_and_falls_back_to_max_limit() {
    assert_eq!(FFLOGS_JOBS_LIMIT_HEADER, "x-rpf-fflogs-jobs-limit");
    let max_limit = 20;
    let mut headers = HeaderMap::new();
    assert_eq!(fflogs_jobs_limit(&headers, max_limit), max_limit);

    headers.insert(FFLOGS_JOBS_LIMIT_HEADER, HeaderValue::from_static("0"));
    assert_eq!(fflogs_jobs_limit(&headers, max_limit), max_limit);

    headers.insert(
        FFLOGS_JOBS_LIMIT_HEADER,
        HeaderValue::from_static("invalid"),
    );
    assert_eq!(fflogs_jobs_limit(&headers, max_limit), max_limit);

    headers.insert(FFLOGS_JOBS_LIMIT_HEADER, HeaderValue::from_static("8"));
    assert_eq!(fflogs_jobs_limit(&headers, max_limit), 8);

    headers.insert(FFLOGS_JOBS_LIMIT_HEADER, HeaderValue::from_static("999"));
    assert_eq!(fflogs_jobs_limit(&headers, max_limit), max_limit);
}

#[test]
fn fflogs_job_payload_does_not_expose_partition() {
    let job = ParseJob {
        content_id: 42,
        name: "Do Dive".to_string(),
        server: "Chocobo".to_string(),
        region: "JP".to_string(),
        candidate_servers: Vec::new(),
        zone_id: 72,
        difficulty_id: 100,
        encounter_id: 1084,
        secondary_encounter_id: None,
        zone_encounters: vec![1084],
        tomestone_expansion: Some("dawntrail".to_string()),
        tomestone_category: Some("trials".to_string()),
        tomestone_clears_category: Some("extreme".to_string()),
        tomestone_zone_slug: Some("trials".to_string()),
        tomestone_encounter_slug: Some("the-minstrels-ballad-enuos-decay".to_string()),
        tomestone_encounter_names: vec!["The Minstrel's Ballad: Enuo's Decay".to_string()],
        tomestone_secondary_encounter_slug: None,
        tomestone_secondary_encounter_names: Vec::new(),
        tomestone_progress_kind: Some("boss_percentage".to_string()),
        lease_token: "lease-token".to_string(),
    };

    let payload = serde_json::to_value(job).expect("job should serialize");

    assert!(payload.get("partition").is_none());
}

#[test]
fn fflogs_lease_key_is_partition_free() {
    let first = normalized_lease_key(42, 72, 100);
    let second = normalized_lease_key(42, 72, 100);

    assert_eq!(first, second);
}

#[test]
fn fflogs_result_payload_ignores_legacy_partition_field() {
    let result: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 72,
        "difficulty_id": 100,
        "partition": 99,
        "encounters": { "1084": 96.17 },
        "lease_token": "lease-token"
    }))
    .expect("legacy partition field should be ignored");

    assert_eq!(result.content_id, 42);
    assert_eq!(result.zone_id, 72);
    assert_eq!(result.difficulty_id, 100);
    assert_eq!(result.encounters.get(&1084), Some(&96.17));
}

#[test]
fn fflogs_result_payload_accepts_success_source_kind_for_debugging() {
    let result: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 72,
        "difficulty_id": 100,
        "encounters": { "1084": 96.17 },
        "source_kind": "fflogs_web_tomestone_web",
        "lease_token": "lease-token"
    }))
    .expect("success source metadata should deserialize");

    assert_eq!(
        result.source_kind.as_deref(),
        Some("fflogs_web_tomestone_web")
    );
}

#[test]
fn fflogs_result_payload_without_phase_progress_deserializes_as_empty() {
    let result: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 72,
        "difficulty_id": 100,
        "encounters": { "1084": 96.17 },
        "lease_token": "lease-token"
    }))
    .expect("old payload without phase_progress should deserialize");

    assert!(result.phase_progress.is_empty());
}

#[test]
fn zone_cache_records_phase_progress_vectors_from_parse_result() {
    let result: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 65,
        "difficulty_id": 100,
        "encounters": { "1079": 96.17 },
        "phase_progress": {
            "1079": [
                {
                    "phase_key": "p2",
                    "phase_name": "Diamond Dust",
                    "order": 2,
                    "boss_percentage": 52.4,
                    "display_text": "P2 52.4%",
                    "source": "tomestone_api"
                }
            ]
        },
        "lease_token": "lease-token"
    }))
    .expect("phase progress payload should deserialize");

    let zone_cache = zone_cache_from_parse_result(result, Utc::now());
    let encounter = zone_cache
        .encounters
        .get("1079")
        .expect("encounter should be stored");

    assert_eq!(
        encounter.phase_progress,
        vec![PhaseProgress {
            phase_key: "p2".to_string(),
            phase_name: "Diamond Dust".to_string(),
            order: 2,
            boss_percentage: Some(52.4),
            display_text: "P2 52.4%".to_string(),
            source: Some("tomestone_api".to_string()),
        }]
    );
}

#[test]
fn zone_cache_records_success_source_kind_without_marking_tomestone_as_estimated() {
    let result: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 72,
        "difficulty_id": 100,
        "encounters": { "1084": 96.17 },
        "is_hidden": false,
        "is_estimated": false,
        "source_kind": "fflogs_web_tomestone_web",
        "lease_token": "lease-token"
    }))
    .expect("success source metadata should deserialize");

    let zone_cache = zone_cache_from_parse_result(result, Utc::now());

    assert!(!zone_cache.estimated);
    assert_eq!(
        zone_cache.source_kind.as_deref(),
        Some("fflogs_web_tomestone_web")
    );
}

#[test]
fn fflogs_abandon_payload_ignores_legacy_partition_field() {
    let abandoned: AbandonFflogsLease = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 72,
        "difficulty_id": 100,
        "partition": 99,
        "lease_token": "lease-token",
        "reason": "site-down"
    }))
    .expect("legacy partition field should be ignored");

    assert_eq!(abandoned.content_id, 42);
    assert_eq!(abandoned.zone_id, 72);
    assert_eq!(abandoned.difficulty_id, 100);
    assert_eq!(abandoned.lease_token, "lease-token");
    assert_eq!(abandoned.reason.as_deref(), Some("site-down"));
}

#[test]
fn fflogs_abandon_payload_accepts_processor_scoped_failure_metadata() {
    let abandoned: AbandonFflogsLease = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 72,
        "difficulty_id": 100,
        "lease_token": "lease-token",
        "reason": "fetch_failed",
        "processor_kind": "docker_fflogs_worker",
        "source_kind": "fflogs_web_tomestone_web",
        "failure_code": "tomestone_missing_requested_encounter",
        "failure_fingerprint": "tomestone_missing_requested_encounter",
        "message": "tomestone response did not include requested encounters [1084]"
    }))
    .expect("processor-scoped failure metadata should deserialize");

    assert_eq!(
        abandoned.processor_kind.as_deref(),
        Some("docker_fflogs_worker")
    );
    assert_eq!(
        abandoned.failure_code.as_deref(),
        Some("tomestone_missing_requested_encounter")
    );
    assert_eq!(
        abandoned.failure_fingerprint.as_deref(),
        Some("tomestone_missing_requested_encounter")
    );
}

#[test]
fn fetch_failed_requires_threshold_before_becoming_final() {
    assert!(should_record_failure_state(FETCH_FAILED_REASON));
    assert!(!failure_state_becomes_final(FETCH_FAILED_REASON, 1, 2));
    assert!(failure_state_becomes_final(FETCH_FAILED_REASON, 2, 2));
    assert!(failure_state_becomes_final(FETCH_FAILED_REASON, 1, 0));
}

#[test]
fn non_fetch_failure_becomes_final_after_threshold() {
    assert!(should_record_failure_state("submit_failed"));
    assert!(!failure_state_becomes_final("submit_failed", 1, 2));
    assert!(failure_state_becomes_final("submit_failed", 2, 2));
}

#[test]
fn tomestone_no_data_is_not_final_until_threshold() {
    assert!(should_record_failure_state(TOMESTONE_NO_DATA_REASON));
    assert!(!failure_state_becomes_final(TOMESTONE_NO_DATA_REASON, 1, 2));
    assert!(failure_state_becomes_final(TOMESTONE_NO_DATA_REASON, 2, 2));
}

#[test]
fn legacy_fetch_failed_tomestone_no_data_state_does_not_block_fetch() {
    assert!(!final_failure_state_blocks_fetch(
        FETCH_FAILED_REASON,
        "tomestone_requested_encounter_empty",
        true
    ));
    assert!(!final_failure_state_blocks_fetch(
        FETCH_FAILED_REASON,
        "tomestone_missing_requested_encounter",
        true
    ));
    assert!(!final_failure_state_blocks_fetch(
        FETCH_FAILED_REASON,
        "tomestone_autocomplete_not_found",
        true
    ));
}

#[test]
fn legacy_fetch_failed_tomestone_no_data_state_resets_before_reclassification() {
    let pending = PendingFflogsFailureState {
        key: normalized_lease_key(42, 72, 100),
        content_id: 42,
        zone_id: 72,
        difficulty_id: 100,
        encounter_id: None,
        processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
        reason: TOMESTONE_NO_DATA_REASON.to_string(),
        source_kind: Some("fflogs_web_tomestone_web".to_string()),
        failure_code: "tomestone_requested_encounter_empty".to_string(),
        failure_fingerprint: "tomestone_requested_encounter_empty".to_string(),
        message: Some("tomestone requested encounters had no usable clear data [1084]".to_string()),
    };

    let filter = legacy_tomestone_no_data_reset_filter("state-id", &pending)
        .expect("tomestone no-data should reset legacy fetch_failed state");
    assert_eq!(filter.get_str("_id"), Ok("state-id"));
    assert_eq!(filter.get_str("reason"), Ok(FETCH_FAILED_REASON));

    let codes = filter
        .get_document("failure_code")
        .expect("failure_code should be an $in filter")
        .get_array("$in")
        .expect("failure code filter should contain known no-data codes");
    assert!(codes
        .iter()
        .any(|code| { code.as_str() == Some("tomestone_requested_encounter_empty") }));

    let update = legacy_tomestone_no_data_reset_update(&pending, Utc::now());
    let set = update
        .get_document("$set")
        .expect("reset update should set fields");
    assert_eq!(set.get_i64("failure_count"), Ok(0));
    assert_eq!(set.get_bool("final_for_processor"), Ok(false));
    assert_eq!(set.get_str("reason"), Ok(TOMESTONE_NO_DATA_REASON));
}

#[test]
fn true_fetch_failed_state_does_not_use_legacy_tomestone_reset() {
    let pending = PendingFflogsFailureState {
        key: normalized_lease_key(42, 72, 100),
        content_id: 42,
        zone_id: 72,
        difficulty_id: 100,
        encounter_id: None,
        processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
        reason: FETCH_FAILED_REASON.to_string(),
        source_kind: Some("fflogs_web_tomestone_web".to_string()),
        failure_code: FETCH_FAILED_REASON.to_string(),
        failure_fingerprint: FETCH_FAILED_REASON.to_string(),
        message: Some("tomestone autocomplete request returned HTTP 503".to_string()),
    };

    assert!(legacy_tomestone_no_data_reset_filter("state-id", &pending).is_none());
}

#[test]
fn real_fetch_failed_and_final_tomestone_no_data_state_block_fetch() {
    assert!(final_failure_state_blocks_fetch(
        FETCH_FAILED_REASON,
        "fetch_failed",
        true
    ));
    assert!(final_failure_state_blocks_fetch(
        TOMESTONE_NO_DATA_REASON,
        "tomestone_requested_encounter_empty",
        true
    ));
    assert!(!final_failure_state_blocks_fetch(
        TOMESTONE_NO_DATA_REASON,
        "tomestone_requested_encounter_empty",
        false
    ));
}

#[test]
fn rate_limit_and_transient_worker_abort_reasons_do_not_record_failure_state() {
    for reason in [
        RATE_LIMIT_DEFERRED_REASON,
        WORKER_CYCLE_ABORTED_REASON,
        WORKER_BATCH_LIMIT_OVERFLOW_REASON,
        WORKER_SHUTDOWN_DEFERRED_REASON,
        UPSTREAM_TRANSIENT_ERROR_REASON,
        "WORKER_CYCLE_ABORTED",
    ] {
        assert!(!should_record_failure_state(reason), "reason={reason}");
        assert!(!failure_state_becomes_final(reason, 100, 2), "reason={reason}");
    }
}

#[test]
fn accepted_abandon_keeps_lease_until_failure_state_can_be_recorded() {
    let key = normalized_lease_key(42, 72, 100);
    let mut leases = HashMap::from([(
        key.clone(),
        crate::web::FflogsLeaseEntry {
            leased_at: Utc::now(),
            client_id: "client-a".to_string(),
            lease_token: "lease-token".to_string(),
            processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
            encounter_id: Some(1084),
            secondary_encounter_id: None,
        },
    )]);

    let abandoned = AbandonFflogsLease {
        content_id: 42,
        zone_id: 72,
        difficulty_id: 100,
        lease_token: "lease-token".to_string(),
        reason: Some(FETCH_FAILED_REASON.to_string()),
        processor_kind: Some("spoofed_processor".to_string()),
        source_kind: Some("fflogs_web_tomestone_web".to_string()),
        failure_code: Some("tomestone_missing_requested_encounter".to_string()),
        failure_fingerprint: Some("tomestone_missing_requested_encounter".to_string()),
        message: Some("tomestone response did not include requested encounters".to_string()),
    };

    let lease_ttl = TimeDelta::try_minutes(15).unwrap();
    let now = Utc::now();
    let validation = validate_abandoned_leases(
        &leases,
        vec![abandoned],
        "client-a",
        "header_processor_ignored",
        lease_ttl,
        now,
    );

    assert_eq!(validation.accepted.len(), 1);
    assert_eq!(validation.rejected_total, 0);
    assert_eq!(validation.failure_states.len(), 1);
    assert_eq!(
        validation.failure_states[0].processor_kind,
        DEFAULT_FFLOGS_PROCESSOR_KIND
    );
    assert!(leases.contains_key(&key));

    let released =
        release_valid_abandoned_leases(&mut leases, &validation.accepted, lease_ttl, now);

    assert_eq!(released, 1);
    assert!(!leases.contains_key(&key));
}

#[test]
fn fflogs_result_encounter_map_skips_zero_percentile_without_clear_evidence() {
    let encounters = HashMap::from([(101, 0.0)]);
    let boss_percentages = HashMap::new();
    let clear_counts = HashMap::from([(101, 0)]);

    let encounter_map = build_fflogs_result_encounter_map(
        encounters,
        boss_percentages,
        clear_counts,
        HashMap::new(),
    );

    assert!(encounter_map.is_empty());
}

#[test]
fn fflogs_result_encounter_map_keeps_zero_percentile_with_positive_clear_count() {
    let encounters = HashMap::from([(101, 0.0)]);
    let boss_percentages = HashMap::new();
    let clear_counts = HashMap::from([(101, 1)]);

    let encounter_map = build_fflogs_result_encounter_map(
        encounters,
        boss_percentages,
        clear_counts,
        HashMap::new(),
    );

    let encounter = encounter_map.get("101").expect("encounter should be kept");
    assert_eq!(encounter.percentile, 0.0);
    assert_eq!(encounter.clear_count, Some(1));
}

#[test]
fn fflogs_result_encounter_map_stores_phase_progress_only_entry() {
    let encounters = HashMap::new();
    let boss_percentages = HashMap::new();
    let clear_counts = HashMap::from([(1079, 3)]);
    let phase_progress = HashMap::from([(
        1079,
        vec![PhaseProgress {
            phase_key: "p4".to_string(),
            phase_name: "Crystallize Time".to_string(),
            order: 4,
            boss_percentage: None,
            display_text: "P4 reached".to_string(),
            source: Some("tomestone_api".to_string()),
        }],
    )]);

    let encounter_map = build_fflogs_result_encounter_map(
        encounters,
        boss_percentages,
        clear_counts,
        phase_progress,
    );

    let encounter = encounter_map
        .get("1079")
        .expect("phase-progress-only encounter should be stored");
    assert_eq!(encounter.percentile, -1.0);
    assert_eq!(encounter.boss_percentage, None);
    assert_eq!(encounter.clear_count, Some(3));
    assert_eq!(encounter.phase_progress.len(), 1);
}

#[test]
fn fflogs_result_encounter_map_accepts_zero_and_filters_out_of_range_phase_progress() {
    let phase_progress = HashMap::from([
        (
            1079,
            vec![PhaseProgress {
                phase_key: "p2".to_string(),
                phase_name: "Diamond Dust".to_string(),
                order: 2,
                boss_percentage: Some(0.0),
                display_text: "P2 0.00%".to_string(),
                source: Some("tomestone_api".to_string()),
            }],
        ),
        (
            1075,
            vec![PhaseProgress {
                phase_key: "p2".to_string(),
                phase_name: "Diamond Dust".to_string(),
                order: 2,
                boss_percentage: Some(100.5),
                display_text: "P2 100.5%".to_string(),
                source: Some("tomestone_api".to_string()),
            }],
        ),
    ]);

    let encounter_map = build_fflogs_result_encounter_map(
        HashMap::new(),
        HashMap::new(),
        HashMap::new(),
        phase_progress,
    );

    assert!(encounter_map.contains_key("1079"));
    assert!(!encounter_map.contains_key("1075"));
}

#[test]
fn fflogs_result_ingests_mechanic_progress_without_a_fabricated_phase_number() {
    let mechanic = PhaseProgress {
        phase_key: "mechanic-splattershed-2".into(),
        phase_name: "Splattershed #2".into(),
        order: 0,
        boss_percentage: Some(35.82),
        display_text: "Splattershed #2 35.82%".into(),
        source: Some("tomestone_api".into()),
    };
    let mut invalid = mechanic.clone();
    invalid.phase_name.clear();
    let mut fabricated_phase = mechanic.clone();
    fabricated_phase.order = 2;
    let phases = HashMap::from([(1079, vec![mechanic.clone(), invalid, fabricated_phase])]);
    let encounter_map =
        build_fflogs_result_encounter_map(HashMap::new(), HashMap::new(), HashMap::new(), phases);
    let stored = &encounter_map
        .get("1079")
        .expect("mechanic should be stored")
        .phase_progress;
    assert_eq!(stored, &vec![mechanic.clone()]);

    let cache = test_zone_cache(Utc::now(), false, false);
    let cache = ZoneCache {
        encounters: encounter_map,
        ..cache
    };
    let resolved = crate::parse_resolver::resolve_parse_data(Some(&cache), 65, 1079, None);
    assert_eq!(resolved.primary_phase_progress, vec![mechanic]);
}

fn test_zone_cache(fetched_at: chrono::DateTime<Utc>, estimated: bool, hidden: bool) -> ZoneCache {
    ZoneCache {
        fetched_at,
        fflogs_fetched_at: None,
        tomestone_fetched_at: None,
        estimated,
        matched_server: None,
        source_kind: None,
        hidden,
        fflogs_hidden: hidden,
        encounters: HashMap::new(),
    }
}

#[test]
fn fflogs_active_fetch_candidates_treat_tomestone_only_cache_as_missing_cache() {
    let now = Utc::now();
    let mut tomestone_only = test_zone_cache(now - TimeDelta::minutes(1), false, false);
    tomestone_only.source_kind = Some("tomestone_web".to_string());
    let stale_fflogs = test_zone_cache(now - TimeDelta::minutes(40), false, false);
    let cached_zones = HashMap::from([(1, stale_fflogs), (2, tomestone_only)]);

    let candidates = active_fflogs_fetch_candidates(vec![1, 2], &cached_zones, 24, 15, now);
    assert_eq!(candidates.content_ids, vec![2, 1]);
}

#[test]
fn fflogs_result_encounter_map_includes_clear_count_only_encounters() {
    let clear_counts = HashMap::from([(1079, 2), (1073, 0)]);
    let result = build_fflogs_result_encounter_map(
        HashMap::from([(1079, -1.0)]),
        HashMap::new(),
        clear_counts,
        HashMap::new(),
    );

    let entry = result.get("1079").expect("clear_count > 0 must be stored");
    assert_eq!(entry.percentile, -1.0);
    assert_eq!(entry.clear_count, Some(2));
    assert!(!result.contains_key("1073"));
}

#[test]
fn fflogs_active_fetch_candidates_prioritize_missing_before_stale_refreshes() {
    let now = Utc::now();
    let member_ids = vec![1, 2, 3, 4];
    let cached_zones = HashMap::from([
        (
            1,
            test_zone_cache(now - TimeDelta::try_minutes(40).unwrap(), false, false),
        ),
        (
            2,
            test_zone_cache(now - TimeDelta::try_hours(2).unwrap(), false, true),
        ),
        (
            4,
            test_zone_cache(now - TimeDelta::try_minutes(5).unwrap(), false, false),
        ),
    ]);

    let candidates = active_fflogs_fetch_candidates(member_ids, &cached_zones, 1, 15, now);

    assert_eq!(candidates.content_ids, vec![3, 1, 2]);
    assert_eq!(candidates.hidden_refresh_candidates, 1);
}

#[test]
fn fflogs_active_visible_refresh_candidates_are_oldest_first() {
    let now = Utc::now();
    let member_ids = vec![1, 2, 3];
    let cached_zones = HashMap::from([
        (
            1,
            test_zone_cache(now - TimeDelta::try_minutes(20).unwrap(), false, false),
        ),
        (
            2,
            test_zone_cache(now - TimeDelta::try_minutes(50).unwrap(), false, false),
        ),
        (
            3,
            test_zone_cache(now - TimeDelta::try_minutes(35).unwrap(), true, false),
        ),
    ]);

    let candidates = active_fflogs_fetch_candidates(member_ids, &cached_zones, 24, 15, now);

    assert_eq!(candidates.content_ids, vec![2, 3, 1]);
    assert_eq!(candidates.hidden_refresh_candidates, 0);
}

const FFLOGS_JOB_ORDER_STALE_ID: u64 = 9_031_001;
const FFLOGS_JOB_ORDER_MISSING_ID: u64 = 9_031_002;

fn test_player(
    content_id: u64,
    name: &str,
    home_world: u16,
    current_world: u16,
    last_seen: chrono::DateTime<Utc>,
) -> crate::player::Player {
    crate::player::Player {
        content_id,
        name: name.to_string(),
        home_world,
        current_world,
        last_seen,
        seen_count: 1,
        account_id: "-1".to_string(),
    }
}

#[test]
fn jp_worker_keeps_jp_anchor_and_jp_home_world_jobs() {
    let now = Utc::now();
    let players = vec![test_player(10, "JP Player", 23, 23, now)];
    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");
    let mut jobs = Vec::new();

    super::append_fflogs_jobs_for_players(
        &mut jobs,
        &[10],
        players,
        super::FflogsJobAppendContext {
            limit: 10,
            worker_region: Some(FflogsWorkerRegion::Jp),
            listing_anchor_world: 23,
            fflogs_info,
            difficulty_id: fflogs_info.difficulty_id.unwrap_or(0) as i32,
        },
    );

    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].region, "JP");
}

#[test]
fn jp_worker_skips_na_anchor_jobs() {
    let now = Utc::now();
    let players = vec![test_player(10, "NA Player", 73, 73, now)];
    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");
    let mut jobs = Vec::new();

    super::append_fflogs_jobs_for_players(
        &mut jobs,
        &[10],
        players,
        super::FflogsJobAppendContext {
            limit: 10,
            worker_region: Some(FflogsWorkerRegion::Jp),
            listing_anchor_world: 73,
            fflogs_info,
            difficulty_id: fflogs_info.difficulty_id.unwrap_or(0) as i32,
        },
    );

    assert!(jobs.is_empty());
}

#[test]
fn oc_worker_allows_jp_home_world_from_oce_anchor_listing() {
    let now = Utc::now();
    let players = vec![test_player(10, "JP Traveler", 23, 21, now)];
    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");
    let mut jobs = Vec::new();

    super::append_fflogs_jobs_for_players(
        &mut jobs,
        &[10],
        players,
        super::FflogsJobAppendContext {
            limit: 10,
            worker_region: Some(FflogsWorkerRegion::Oc),
            listing_anchor_world: 21,
            fflogs_info,
            difficulty_id: fflogs_info.difficulty_id.unwrap_or(0) as i32,
        },
    );

    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].region, "JP");
}

#[test]
fn oc_worker_skips_non_oce_anchor_listing_even_if_home_world_is_oce() {
    let now = Utc::now();
    let players = vec![test_player(10, "OCE Visitor", 21, 23, now)];
    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");
    let mut jobs = Vec::new();

    super::append_fflogs_jobs_for_players(
        &mut jobs,
        &[10],
        players,
        super::FflogsJobAppendContext {
            limit: 10,
            worker_region: Some(FflogsWorkerRegion::Oc),
            listing_anchor_world: 23,
            fflogs_info,
            difficulty_id: fflogs_info.difficulty_id.unwrap_or(0) as i32,
        },
    );

    assert!(jobs.is_empty());
}

#[test]
fn global_worker_keeps_existing_cross_region_behavior() {
    let now = Utc::now();
    let players = vec![test_player(10, "NA Player", 73, 73, now)];
    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");
    let mut jobs = Vec::new();

    super::append_fflogs_jobs_for_players(
        &mut jobs,
        &[10],
        players,
        super::FflogsJobAppendContext {
            limit: 10,
            worker_region: None,
            listing_anchor_world: 73,
            fflogs_info,
            difficulty_id: fflogs_info.difficulty_id.unwrap_or(0) as i32,
        },
    );

    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].region, "NA");
}

#[test]
fn contribute_fflogs_jobs_preserves_fetch_candidate_priority_under_limit() {
    let now = Utc::now();
    let players = vec![
        test_player(FFLOGS_JOB_ORDER_STALE_ID, "Stale First", 74, 74, now),
        test_player(
            FFLOGS_JOB_ORDER_MISSING_ID,
            "Missing Priority",
            74,
            74,
            now,
        ),
    ];
    let ordered_fetch_candidates = vec![FFLOGS_JOB_ORDER_MISSING_ID, FFLOGS_JOB_ORDER_STALE_ID];
    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");

    let mut jobs = Vec::new();
    super::append_fflogs_jobs_for_players(
        &mut jobs,
        &ordered_fetch_candidates,
        players,
        super::FflogsJobAppendContext {
            limit: 1,
            worker_region: None,
            listing_anchor_world: 74,
            fflogs_info,
            difficulty_id: fflogs_info.difficulty_id.unwrap_or(0) as i32,
        },
    );

    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].content_id, FFLOGS_JOB_ORDER_MISSING_ID);
}

#[test]
fn normalize_clear_percentile_clamps_valid_values_and_rejects_non_finite() {
    let mut encounters = HashMap::new();
    encounters.insert(1, f64::NAN);
    encounters.insert(2, f64::INFINITY);
    encounters.insert(3, 145.6);
    encounters.insert(4, 0.0);
    encounters.insert(5, -5.0);

    let mut clear_counts = HashMap::new();
    clear_counts.insert(4, 2);

    let result = build_fflogs_result_encounter_map(
        encounters,
        HashMap::new(),
        clear_counts,
        HashMap::new(),
    );

    assert!(!result.contains_key("1"));
    assert!(!result.contains_key("2"));
    assert_eq!(result.get("3").map(|entry| entry.percentile), Some(100.0));
    assert_eq!(result.get("4").map(|entry| entry.percentile), Some(0.0));
    assert!(!result.contains_key("5"));
}

#[test]
fn allocate_jobs_skips_active_leases_before_enforcing_limit() {
    let now = Utc::now();
    let mut listing1 = crate::web::test_support::sample_listing();
    listing1.id = 1;
    listing1.duty = 1010;
    listing1.category = crate::listing::DutyCategory::HighEndDuty;
    listing1.home_world = 74;
    listing1.current_world = 74;
    listing1.created_world = 74;
    listing1.jobs_present = vec![19, 24, 0, 0, 0, 0, 0, 0];
    listing1.member_jobs = vec![19, 24];
    listing1.member_content_ids = vec![1001, 1002];

    let mut listing2 = crate::web::test_support::sample_listing();
    listing2.id = 2;
    listing2.duty = 1010;
    listing2.category = crate::listing::DutyCategory::HighEndDuty;
    listing2.home_world = 74;
    listing2.current_world = 74;
    listing2.created_world = 74;
    listing2.jobs_present = vec![19, 0, 0, 0, 0, 0, 0, 0];
    listing2.member_jobs = vec![19];
    listing2.member_content_ids = vec![2001];

    let listings = vec![
        crate::listing_container::QueriedListing {
            created_at: now,
            updated_at: now,
            updated_minute: now,
            time_left: 1000.0,
            expires_at_timestamp: None,
            listing: listing1,
        },
        crate::listing_container::QueriedListing {
            created_at: now,
            updated_at: now,
            updated_minute: now,
            time_left: 900.0,
            expires_at_timestamp: None,
            listing: listing2,
        },
    ];

    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");
    let difficulty_id = fflogs_info.difficulty_id.unwrap_or(0) as i32;
    let active_leases: std::collections::HashSet<crate::web::FflogsLeaseKey> = [1001u64, 1002u64]
        .into_iter()
        .map(|cid| super::normalized_lease_key(cid, fflogs_info.zone_id, difficulty_id))
        .collect();

    let (batches, all_member_ids) = super::prepare_listing_job_batches(&listings, &active_leases);
    assert_eq!(all_member_ids, vec![2001]);

    let parse_docs = HashMap::new();
    let final_failure_keys = std::collections::HashSet::new();
    let prioritized_content_ids = std::collections::HashSet::new();
    let selection_input = super::JobSelectionInput {
        parse_docs: &parse_docs,
        final_failure_keys: &final_failure_keys,
        active_leases: &active_leases,
        prioritized_content_ids: &prioritized_content_ids,
        hidden_cache_ttl_hours: 24,
        active_parse_refresh_minutes: 15,
        active_refresh_now: now,
    };
    let (prepared, needing_player_ids, _) =
        super::prepare_listings_needing_fetch(batches, &selection_input);
    assert_eq!(needing_player_ids, vec![2001]);

    let players = vec![test_player(2001, "Unleased Player", 74, 74, now)];
    let jobs = super::assemble_jobs_from_prepared(prepared, players, 1, None);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].content_id, 2001);
}

#[test]
fn release_committed_leases_only_releases_matching_committed_tokens() {
    let now = Utc::now();
    let key1 = super::normalized_lease_key(101, 73, 101);
    let key2 = super::normalized_lease_key(202, 73, 101);
    let mut leases = HashMap::new();
    leases.insert(
        key1.clone(),
        crate::web::FflogsLeaseEntry {
            leased_at: now,
            client_id: "worker-a".to_string(),
            lease_token: "token-1".to_string(),
            processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
            encounter_id: Some(101),
            secondary_encounter_id: None,
        },
    );
    leases.insert(
        key2.clone(),
        crate::web::FflogsLeaseEntry {
            leased_at: now,
            client_id: "worker-b".to_string(),
            lease_token: "token-new".to_string(),
            processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
            encounter_id: Some(101),
            secondary_encounter_id: None,
        },
    );

    let released = super::release_committed_leases(
        &mut leases,
        &[
            (key1.clone(), "token-1".to_string()),
            (key2.clone(), "token-stale".to_string()),
        ],
        "worker-a",
    );

    assert_eq!(released, 1);
    assert!(!leases.contains_key(&key1));
    assert!(leases.contains_key(&key2));
}

#[test]
fn fflogs_jobs_strictly_skip_zero_and_invalid_home_world_without_candidate_fallback() {
    let now = Utc::now();
    let players = vec![
        test_player(10, "Zero Home", 0, 74, now),
        test_player(11, "Invalid Home", 9999, 74, now),
        test_player(12, "Valid Home", 74, 74, now),
    ];
    let fflogs_info = crate::fflogs::mapping::get_fflogs_encounter(1010).expect("duty should map");
    let mut jobs = Vec::new();

    super::append_fflogs_jobs_for_players(
        &mut jobs,
        &[10, 11, 12],
        players,
        super::FflogsJobAppendContext {
            limit: 10,
            worker_region: None,
            listing_anchor_world: 74,
            fflogs_info,
            difficulty_id: fflogs_info.difficulty_id.unwrap_or(0) as i32,
        },
    );

    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].content_id, 12);
    assert_eq!(jobs[0].server, "Coeurl");
    assert!(jobs[0].candidate_servers.is_empty());
}

#[test]
fn fflogs_result_deserializes_fflogs_queried_encounters_and_builds_clear_filter() {
    let parsed: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 73,
        "difficulty_id": 101,
        "encounters": { "101": 92.5 },
        "fflogs_queried_encounters": [101, 102],
        "lease_token": "tok"
    }))
    .unwrap();
    assert_eq!(parsed.fflogs_queried_encounters, Some(vec![101, 102]));

    let filter = fflogs_failure_state_clear_filter(42, 73, 101);
    assert_eq!(filter.get_i64("content_id"), Ok(42));
    assert_eq!(filter.get_i32("zone_id"), Ok(73));
    assert_eq!(filter.get_i32("difficulty_id"), Ok(101));
}

#[test]
fn fflogs_jobs_sort_globally_across_listings_and_populate_manifest_metadata() {
    let now = Utc::now();
    let older_update = now - TimeDelta::minutes(10);
    let newer_update = now - TimeDelta::minutes(2);
    let stale_older = now - TimeDelta::minutes(40);
    let stale_newer = now - TimeDelta::minutes(25);

    // Listing 1 (updated later) has a stale player (slot 0) and a newer missing player? No:
    // Listing 1 has visible-refresh-due players; Listing 2 (older listing) has a missing-cache player
    // AND Listing 3 (newest listing) has a missing-cache player at slot 1 vs slot 0.
    // Global order must be:
    // 1) MissingCache from newer listing / smaller slot_index
    // 2) MissingCache from older listing
    // 3) VisibleRefreshDue with older fetched_at (regardless of listing order)
    let mut l1 = crate::web::test_support::sample_listing();
    l1.id = 1;
    l1.duty = 1075; // M12S (zone 73, enc 104, sec 105)
    l1.category = crate::listing::DutyCategory::HighEndDuty;
    l1.home_world = 74;
    l1.current_world = 74;
    l1.created_world = 74;
    l1.jobs_present = vec![19, 24, 0, 0, 0, 0, 0, 0];
    l1.member_jobs = vec![19, 24];
    l1.member_content_ids = vec![1001, 1002];

    let mut l2 = crate::web::test_support::sample_listing();
    l2.id = 2;
    l2.duty = 1075;
    l2.category = crate::listing::DutyCategory::HighEndDuty;
    l2.home_world = 74;
    l2.current_world = 74;
    l2.created_world = 74;
    l2.jobs_present = vec![19, 24, 0, 0, 0, 0, 0, 0];
    l2.member_jobs = vec![19, 24];
    l2.member_content_ids = vec![2001, 2002];

    let listings = vec![
        crate::listing_container::QueriedListing {
            created_at: now,
            updated_at: older_update,
            updated_minute: older_update,
            time_left: 1000.0,
            expires_at_timestamp: None,
            listing: l1,
        },
        crate::listing_container::QueriedListing {
            created_at: now,
            updated_at: newer_update,
            updated_minute: newer_update,
            time_left: 900.0,
            expires_at_timestamp: None,
            listing: l2,
        },
    ];

    let parse_docs = HashMap::from([
        (
            1001,
            crate::mongo::ParseCacheDoc {
                content_id: 1001,
                zones: HashMap::from([(
                    "73:101".to_string(),
                    ZoneCache {
                        fflogs_fetched_at: Some(stale_older),
                        ..test_zone_cache(stale_older, false, false)
                    },
                )]),
            },
        ),
        (
            1002,
            crate::mongo::ParseCacheDoc {
                content_id: 1002,
                zones: HashMap::from([(
                    "73:101".to_string(),
                    ZoneCache {
                        fflogs_fetched_at: Some(stale_newer),
                        ..test_zone_cache(stale_newer, false, false)
                    },
                )]),
            },
        ),
        (
            2002,
            crate::mongo::ParseCacheDoc {
                content_id: 2002,
                zones: HashMap::from([(
                    "73:101".to_string(),
                    ZoneCache {
                        fflogs_fetched_at: Some(stale_older),
                        ..test_zone_cache(stale_older, false, false)
                    },
                )]),
            },
        ),
    ]);

    let active_leases = std::collections::HashSet::new();
    let final_failure_keys = std::collections::HashSet::new();
    let prioritized_content_ids = std::collections::HashSet::new();
    let (batches, _) = super::prepare_listing_job_batches(&listings, &active_leases);
    let selection_input = super::JobSelectionInput {
        parse_docs: &parse_docs,
        final_failure_keys: &final_failure_keys,
        active_leases: &active_leases,
        prioritized_content_ids: &prioritized_content_ids,
        hidden_cache_ttl_hours: 24,
        active_parse_refresh_minutes: 15,
        active_refresh_now: now,
    };
    let (prepared, needing_ids, _) =
        super::prepare_listings_needing_fetch(batches, &selection_input);
    // Expected global order:
    // - 2001 (MissingCache)
    // - 2002 (VisibleRefreshDue, stale_older, newer_update)
    // - 1001 (VisibleRefreshDue, stale_older, older_update)
    // - 1002 (VisibleRefreshDue, stale_newer, older_update)
    assert_eq!(needing_ids, vec![2001, 2002, 1001, 1002]);

    let players = vec![
        test_player(1001, "OlderListingStale", 74, 74, now),
        test_player(1002, "NewerFetchedStale", 74, 74, now),
        test_player(2001, "MissingFromL2", 74, 74, now),
        test_player(2002, "NewerListingStale", 74, 74, now),
    ];

    let limited_jobs = super::assemble_jobs_from_prepared(prepared, players, 2, None);
    assert_eq!(limited_jobs.len(), 2);
    assert_eq!(limited_jobs[0].content_id, 2001);
    assert_eq!(limited_jobs[1].content_id, 2002);
    assert_eq!(limited_jobs[0].zone_encounters, vec![101, 102, 103, 104, 105]);
    assert_eq!(limited_jobs[0].tomestone_expansion.as_deref(), Some("dawntrail"));
    assert_eq!(limited_jobs[0].tomestone_category.as_deref(), Some("raids"));
    assert_eq!(limited_jobs[0].tomestone_clears_category.as_deref(), Some("savage"));
    assert_eq!(limited_jobs[0].tomestone_progress_kind.as_deref(), Some("boss_percentage"));
    assert_eq!(
        limited_jobs[0].tomestone_secondary_encounter_slug.as_deref(),
        Some("lindwurm-ii")
    );
}

#[test]
fn fflogs_lease_ttl_expiry_client_cap_and_result_bounds_are_enforced() {
    use crate::web::parse_ingest_common::{
        count_active_client_leases, has_valid_parse_result_bounds, lease_matches,
    };

    let now = Utc::now();
    let ttl = TimeDelta::try_minutes(15).unwrap();
    let active_lease = crate::web::FflogsLeaseEntry {
        leased_at: now - TimeDelta::try_minutes(5).unwrap(),
        client_id: "worker-a".to_string(),
        lease_token: "tok-active".to_string(),
        processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
        encounter_id: Some(101),
        secondary_encounter_id: None,
    };
    let expired_lease = crate::web::FflogsLeaseEntry {
        leased_at: now - TimeDelta::try_minutes(15).unwrap(),
        client_id: "worker-a".to_string(),
        lease_token: "tok-expired".to_string(),
        processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
        encounter_id: Some(101),
        secondary_encounter_id: None,
    };

    assert!(lease_matches(Some(&active_lease), "worker-a", "tok-active", ttl, now));
    assert!(!lease_matches(Some(&expired_lease), "worker-a", "tok-expired", ttl, now));

    let leases = HashMap::from([
        (normalized_lease_key(1, 73, 101), active_lease),
        (normalized_lease_key(2, 73, 101), expired_lease),
    ]);
    assert_eq!(count_active_client_leases(&leases, "worker-a", ttl, now), 1);

    assert!(has_valid_parse_result_bounds(16, 16, 16, 16));
    assert!(!has_valid_parse_result_bounds(17, 0, 0, 0));
}

#[test]
fn prepare_listing_job_batches_skips_non_normal_duty_type_with_colliding_duty_id() {
    let now = Utc::now();
    let mut fate_listing = crate::web::test_support::sample_listing();
    fate_listing.duty = 280; // TerritoryType 280 (Western La Noscea FATE) vs UCoB 280
    fate_listing.duty_type = crate::listing::DutyType::Other;
    fate_listing.category = crate::listing::DutyCategory::HighEndDuty;
    fate_listing.member_content_ids = vec![1001, 1002];

    let listings = vec![crate::listing_container::QueriedListing {
        created_at: now,
        updated_at: now,
        updated_minute: now,
        time_left: 1000.0,
        expires_at_timestamp: None,
        listing: fate_listing,
    }];

    let (batches, member_ids) =
        super::prepare_listing_job_batches(&listings, &std::collections::HashSet::new());
    assert!(batches.is_empty());
    assert!(member_ids.is_empty());
}

#[test]
fn prepare_listing_job_batches_caps_by_slots_available_and_skips_empty_slots() {
    let now = Utc::now();
    let mut listing = crate::web::test_support::sample_listing();
    listing.id = 42;
    listing.duty = 1010;
    listing.slots_available = 3;
    listing.jobs_present = vec![19, 0, 24, 31];
    listing.member_jobs = vec![19, 22, 24, 31];
    listing.member_content_ids = vec![1001, 1002, 1003, 1004];

    let listings = vec![crate::listing_container::QueriedListing {
        created_at: now,
        updated_at: now,
        updated_minute: now,
        time_left: 1000.0,
        expires_at_timestamp: None,
        listing,
    }];

    let (batches, member_ids) =
        super::prepare_listing_job_batches(&listings, &std::collections::HashSet::new());
    assert_eq!(batches.len(), 1);
    // Slot 1 is Empty (jobs_present[1] == 0) and slot 3 is beyond slots_available == 3.
    assert_eq!(member_ids, vec![1001, 1003]);
}

#[tokio::test]
async fn contribute_fflogs_results_returns_500_write_failure_on_db_error_and_keeps_lease() {
    let config: crate::config::Config = toml::from_str(
        r#"
[web]
host = "127.0.0.1:0"

[mongo]
url = "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=50&connectTimeoutMS=50"
"#,
    )
    .unwrap();
    let mongo = mongodb::Client::with_uri_str(&config.mongo.url)
        .await
        .unwrap();
    let state = crate::web::State::from_config(std::sync::Arc::new(config), mongo).unwrap();

    let key = normalized_lease_key(42, 73, 101);
    {
        let mut leases = state.fflogs_job_leases.write().await;
        leases.insert(
            key.clone(),
            crate::web::FflogsLeaseEntry {
                leased_at: Utc::now(),
                client_id: "fflogs-worker".to_string(),
                lease_token: "tok-42".to_string(),
                processor_kind: DEFAULT_FFLOGS_PROCESSOR_KIND.to_string(),
                encounter_id: Some(101),
                secondary_encounter_id: None,
            },
        );
    }

    let guard_ctx = crate::web::ingest_guard::GuardContext {
        client_id: "fflogs-worker".to_string(),
        request_identity: "client:fflogs-worker".to_string(),
        auth_failure_identity: "auth-failure:ip:127.0.0.1".to_string(),
        signature_verified: true,
        open_aggregate_limited: false,
    };

    let result: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 73,
        "difficulty_id": 101,
        "encounters": { "101": 90.0 },
        "lease_token": "tok-42"
    }))
    .unwrap();

    let response = super::contribute_fflogs_results_handler_with_guard(
        std::sync::Arc::clone(&state),
        guard_ctx.clone(),
        vec![result],
    )
    .await
    .unwrap();
    assert_eq!(
        response.status(),
        warp::http::StatusCode::INTERNAL_SERVER_ERROR
    );
    let body = warp::hyper::body::to_bytes(response.into_body())
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "write_failure");
    assert_eq!(json["accepted"], 1);
    assert_eq!(json["updated"], 0);
    assert!(state.fflogs_job_leases.read().await.contains_key(&key));

    // Pure lease rejection without any DB failure remains 200 OK "partial".
    let rejected_only: ParseResult = serde_json::from_value(serde_json::json!({
        "content_id": 42,
        "zone_id": 73,
        "difficulty_id": 101,
        "encounters": { "101": 90.0 },
        "lease_token": "wrong-token"
    }))
    .unwrap();
    let rejected_resp = super::contribute_fflogs_results_handler_with_guard(
        state,
        guard_ctx,
        vec![rejected_only],
    )
    .await
    .unwrap();
    assert_eq!(rejected_resp.status(), warp::http::StatusCode::OK);
    let rej_body = warp::hyper::body::to_bytes(rejected_resp.into_body())
        .await
        .unwrap();
    let rej_json: serde_json::Value = serde_json::from_slice(&rej_body).unwrap();
    assert_eq!(rej_json["status"], "partial");
    assert_eq!(rej_json["accepted"], 0);
    assert_eq!(rej_json["rejected"], 1);
}

#[test]
fn prepare_listings_needing_fetch_sorts_prioritized_content_ids_first() {
    let now = Utc::now();
    let mut listing = crate::web::test_support::sample_listing();
    listing.id = 1;
    listing.duty = 1010;
    listing.category = crate::listing::DutyCategory::HighEndDuty;
    listing.home_world = 73;
    listing.current_world = 73;
    listing.created_world = 73;
    listing.jobs_present = vec![19, 24, 0, 0, 0, 0, 0, 0];
    listing.member_jobs = vec![19, 24];
    listing.member_content_ids = vec![1001, 1002];

    let listings = vec![crate::listing_container::QueriedListing {
        created_at: now,
        updated_at: now,
        updated_minute: now,
        time_left: 1000.0,
        expires_at_timestamp: None,
        listing,
    }];
    let active_leases = std::collections::HashSet::new();
    let final_failure_keys = std::collections::HashSet::new();
    let parse_docs = HashMap::new();
    let prioritized_content_ids = std::collections::HashSet::from([1002u64]);

    let (batches, _) = super::prepare_listing_job_batches(&listings, &active_leases);
    let selection_input = super::JobSelectionInput {
        parse_docs: &parse_docs,
        final_failure_keys: &final_failure_keys,
        active_leases: &active_leases,
        prioritized_content_ids: &prioritized_content_ids,
        hidden_cache_ttl_hours: 24,
        active_parse_refresh_minutes: 15,
        active_refresh_now: now,
    };

    let (_, needing_ids, _) = super::prepare_listings_needing_fetch(batches, &selection_input);
    assert_eq!(needing_ids, vec![1002, 1001]);
}
