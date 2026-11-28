use chrono::{DateTime, TimeDelta, Utc};
use futures_util::StreamExt;
use mongodb::{bson::doc, Collection};
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    convert::Infallible,
    net::SocketAddr,
    sync::{atomic::Ordering as AtomicOrdering, Arc},
};
use uuid::Uuid;
use warp::{http::HeaderMap, Reply};

use super::ingest_guard::{CapabilityScope, GuardContext, IngestEndpoint};
use super::parse_ingest_common::{
    authorize_jobs_request, build_parse_job, build_pending_failure_state,
    count_active_client_leases, first_valid_listing_world, has_valid_parse_result_bounds,
    is_non_recordable_common_reason, lease_matches, parse_jobs_limit, parse_processor_kind,
    parse_results_response, parse_worker_region, payload_too_large_response,
    release_committed_leases, release_valid_abandoned_leases,
    resolve_exact_player_home_server_and_region, should_dispatch_for_worker_region,
    snapshot_active_leases, snapshot_prioritized_content_ids, upsert_failure_states_batch,
    zone_cache_from_fields, AbandonMetadata, AcceptedAbandonedLease, FailureTarget,
    JobFailureStateDoc, ParseJob, ParseLeaseAbandonResponse, ParseResultFields,
    ParseResultsResponse, PendingFailureState, WorkerRegion, FAILURE_RETRY_COOLDOWN,
    TOMESTONE_CHALLENGE_COOLDOWN_REASON, TOMESTONE_RATE_LIMITED_REASON,
};
#[cfg(test)]
use super::parse_ingest_common::{
    UPSTREAM_TRANSIENT_ERROR_REASON, WORKER_BATCH_LIMIT_OVERFLOW_REASON,
    WORKER_CYCLE_ABORTED_REASON, WORKER_SHUTDOWN_DEFERRED_REASON,
};
use super::{State, TomestoneLeaseEntry, TomestoneLeaseKey, TOMESTONE_LEASE_TTL_MINUTES};
use crate::listing_container::QueriedListing;
use crate::mongo::{
    get_current_listings, get_parse_docs, get_players_by_content_ids, ParseCacheDoc,
    ParseCacheProvider, ZoneCache,
};

#[cfg(test)]
pub(super) const TOMESTONE_JOB_MODE_HEADER: &str = "x-rpf-tomestone-job-mode";
pub(super) const TOMESTONE_JOBS_LIMIT_HEADER: &str = "x-rpf-tomestone-jobs-limit";
pub(super) const TOMESTONE_PROCESSOR_KIND_HEADER: &str = "x-rpf-tomestone-processor-kind";
pub(super) const TOMESTONE_WORKER_REGION_HEADER: &str = "x-rpf-tomestone-worker-region";
pub(super) const DEFAULT_TOMESTONE_PROCESSOR_KIND: &str = "docker_tomestone_worker";

pub type TomestoneJob = ParseJob;

#[derive(Debug, serde::Deserialize)]
pub struct TomestoneResult {
    pub content_id: u64,
    pub zone_id: u32,
    #[serde(default)]
    pub difficulty_id: i32,
    #[serde(default)]
    pub encounter_id: u32,
    #[serde(default)]
    pub encounters: HashMap<i32, f64>,
    #[serde(default)]
    pub boss_percentages: HashMap<i32, f64>,
    #[serde(default)]
    pub clear_counts: HashMap<i32, i32>,
    #[serde(default)]
    pub phase_progress: HashMap<i32, Vec<crate::mongo::PhaseProgress>>,
    #[serde(default)]
    pub tomestone_queried_encounters: Option<Vec<i32>>,
    /// Kept for Tomestone wire payload parity; server enforces `hidden = false` and `estimated = false`.
    #[allow(dead_code)]
    #[serde(default)]
    pub is_hidden: bool,
    /// Kept for Tomestone wire payload parity; server enforces `hidden = false` and `estimated = false`.
    #[allow(dead_code)]
    #[serde(default)]
    pub is_estimated: bool,
    #[serde(default)]
    pub matched_server: Option<String>,
    #[serde(default)]
    pub source_kind: Option<String>,
    #[serde(default)]
    pub lease_token: String,
}

#[derive(Debug, serde::Deserialize)]
pub struct AbandonTomestoneLease {
    pub content_id: u64,
    pub zone_id: u32,
    #[serde(default)]
    pub difficulty_id: i32,
    #[serde(default)]
    pub encounter_id: u32,
    #[serde(default)]
    pub lease_token: String,
    #[serde(default)]
    pub reason: Option<String>,
    /// Retained for wire compatibility; server derives processor_kind from the issued lease.
    #[allow(dead_code)]
    #[serde(default)]
    pub processor_kind: Option<String>,
    #[serde(default)]
    pub source_kind: Option<String>,
    #[serde(default)]
    pub failure_code: Option<String>,
    #[serde(default)]
    pub failure_fingerprint: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

pub(super) fn normalized_tomestone_lease_key(
    content_id: u64,
    zone_id: u32,
    difficulty_id: i32,
    encounter_id: u32,
) -> TomestoneLeaseKey {
    TomestoneLeaseKey {
        content_id,
        zone_id,
        difficulty_id,
        encounter_id,
    }
}

pub(super) fn should_record_tomestone_failure_state(reason: &str) -> bool {
    let trimmed = reason.trim();
    !is_non_recordable_common_reason(trimmed)
        && !trimmed.eq_ignore_ascii_case(TOMESTONE_RATE_LIMITED_REASON)
        && !trimmed.eq_ignore_ascii_case(TOMESTONE_CHALLENGE_COOLDOWN_REASON)
}

#[cfg(test)]
pub(super) fn tomestone_failure_state_becomes_final(
    reason: &str,
    failure_count: i64,
    threshold: u32,
) -> bool {
    should_record_tomestone_failure_state(reason) && failure_count >= threshold.max(1) as i64
}

fn tomestone_failure_state_id(
    key: &TomestoneLeaseKey,
    processor_kind: &str,
    failure_fingerprint: &str,
) -> String {
    format!(
        "{}:{}:{}:{}:{}:{}",
        key.content_id,
        key.zone_id,
        key.difficulty_id,
        key.encounter_id,
        processor_kind,
        failure_fingerprint
    )
}

type PendingTomestoneFailureState = PendingFailureState<TomestoneLeaseKey>;

struct AbandonedTomestoneLeaseValidation {
    accepted: Vec<AcceptedAbandonedLease<TomestoneLeaseKey>>,
    rejected_total: usize,
    reasons: HashSet<String>,
    failure_states: Vec<PendingTomestoneFailureState>,
}

fn validate_abandoned_tomestone_leases(
    leases: &HashMap<TomestoneLeaseKey, TomestoneLeaseEntry>,
    abandoned_leases: Vec<AbandonTomestoneLease>,
    client_id: &str,
    request_processor_kind: &str,
    lease_ttl: TimeDelta,
    now: DateTime<Utc>,
) -> AbandonedTomestoneLeaseValidation {
    let mut accepted = Vec::new();
    let mut rejected_total = 0usize;
    let mut seen = HashSet::new();
    let mut reasons = HashSet::new();
    let mut failure_states = Vec::new();

    for abandoned in abandoned_leases {
        if let Some(reason) = abandoned.reason.as_deref() {
            let reason = reason.trim();
            if !reason.is_empty() {
                reasons.insert(reason.to_string());
            }
        }

        let key = normalized_tomestone_lease_key(
            abandoned.content_id,
            abandoned.zone_id,
            abandoned.difficulty_id,
            abandoned.encounter_id,
        );
        if !seen.insert((key.clone(), abandoned.lease_token.clone())) {
            rejected_total += 1;
            continue;
        }

        let Some(lease) = leases.get(&key) else {
            rejected_total += 1;
            continue;
        };
        if !lease_matches(Some(lease), client_id, &abandoned.lease_token, lease_ttl, now) {
            rejected_total += 1;
            continue;
        }

        if let Some(failure_state) = build_pending_failure_state(
            key.clone(),
            FailureTarget {
                content_id: key.content_id,
                zone_id: key.zone_id,
                difficulty_id: key.difficulty_id,
                encounter_id: Some(key.encounter_id),
            },
            AbandonMetadata {
                reason: abandoned.reason.as_deref(),
                source_kind: abandoned.source_kind.as_deref(),
                failure_code: abandoned.failure_code.as_deref(),
                failure_fingerprint: abandoned.failure_fingerprint.as_deref(),
                message: abandoned.message.as_deref(),
            },
            &lease.processor_kind,
            request_processor_kind,
            should_record_tomestone_failure_state,
        ) {
            failure_states.push(failure_state);
        }

        accepted.push(AcceptedAbandonedLease {
            key,
            client_id: client_id.to_string(),
            lease_token: abandoned.lease_token,
        });
    }

    AbandonedTomestoneLeaseValidation {
        accepted,
        rejected_total,
        reasons,
        failure_states,
    }
}

pub(super) async fn get_final_tomestone_failure_keys(
    collection: Collection<mongodb::bson::Document>,
    content_ids: &[u64],
    processor_kind: &str,
) -> anyhow::Result<HashSet<(u64, u32, i32, u32)>> {
    if content_ids.is_empty() {
        return Ok(HashSet::new());
    }

    let ids = content_ids.iter().map(|id| *id as i64).collect::<Vec<_>>();
    let now = Utc::now();
    let mut cursor = collection
        .clone_with_type::<JobFailureStateDoc>()
        .find(
            doc! {
                "content_id": { "$in": ids },
                "processor_kind": processor_kind,
                "final_for_processor": true,
                "last_failed_at": { "$gt": now - FAILURE_RETRY_COOLDOWN },
            },
            None,
        )
        .await?;

    let mut final_keys = HashSet::new();
    while let Some(doc) = cursor.next().await.transpose()? {
        if doc.content_id >= 0
            && doc.zone_id >= 0
            && doc.last_failed_at > now - FAILURE_RETRY_COOLDOWN
            && doc.final_for_processor
        {
            if let Some(encounter_id) = doc.encounter_id.filter(|id| *id >= 0) {
                final_keys.insert((
                    doc.content_id as u64,
                    doc.zone_id as u32,
                    doc.difficulty_id,
                    encounter_id as u32,
                ));
            }
        }
    }

    Ok(final_keys)
}

async fn record_tomestone_failure_states_batch(
    collection: Collection<mongodb::bson::Document>,
    pending_states: &[PendingTomestoneFailureState],
    threshold: u32,
) -> anyhow::Result<crate::mongo::BatchUpdateSummary> {
    let mut order = Vec::with_capacity(pending_states.len());
    let mut by_id: HashMap<String, &PendingTomestoneFailureState> = HashMap::new();
    for pending in pending_states {
        let id = tomestone_failure_state_id(
            &pending.key,
            &pending.processor_kind,
            &pending.failure_fingerprint,
        );
        if !by_id.contains_key(&id) {
            order.push(id.clone());
        }
        by_id.insert(id, pending);
    }

    let entries = order
        .into_iter()
        .filter_map(|id| by_id.remove(&id).map(|pending| (id, pending)))
        .collect::<Vec<_>>();

    upsert_failure_states_batch(
        collection,
        &entries,
        threshold,
        should_record_tomestone_failure_state,
        None,
    )
    .await
}

pub(super) fn tomestone_failure_state_clear_filter(
    content_id: u64,
    zone_id: u32,
    difficulty_id: i32,
    encounter_id: u32,
) -> mongodb::bson::Document {
    doc! {
        "content_id": content_id as i64,
        "zone_id": zone_id as i32,
        "difficulty_id": difficulty_id,
        "encounter_id": encounter_id as i32,
    }
}

async fn clear_tomestone_failure_states_batch(
    collection: Collection<mongodb::bson::Document>,
    filters: &[mongodb::bson::Document],
) -> anyhow::Result<usize> {
    crate::mongo::run_batched_deletes(&collection, filters, 0).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ActiveTomestoneFetchPriority {
    MissingCache,
    RefreshDue,
}

pub(super) fn is_tomestone_encounter_due(
    zone_cache: Option<&ZoneCache>,
    encounter_id: u32,
    secondary_encounter_id: Option<u32>,
    active_refresh_minutes: i64,
    now: DateTime<Utc>,
) -> (bool, Option<DateTime<Utc>>) {
    let Some(cache) = zone_cache else {
        return (true, None);
    };

    let target_encounter_id = secondary_encounter_id.unwrap_or(encounter_id);
    if cache
        .encounters
        .get(&target_encounter_id.to_string())
        .is_some_and(|enc| enc.percentile > 0.0 || enc.clear_count.unwrap_or(0) > 0)
    {
        return (false, None);
    }

    let Some(tomestone_fetched_at) =
        cache.effective_tomestone_fetched_at(encounter_id, secondary_encounter_id)
    else {
        return (true, None);
    };

    let refresh_threshold = now - TimeDelta::try_minutes(active_refresh_minutes.max(1)).unwrap();
    (
        tomestone_fetched_at <= refresh_threshold,
        Some(tomestone_fetched_at),
    )
}

fn resolve_tomestone_player_server_and_region(
    player: &crate::player::Player,
) -> Option<(String, String)> {
    resolve_exact_player_home_server_and_region(player)
}

struct TomestoneListingBatch {
    fflogs_info: &'static crate::fflogs::FFLogsEncounter,
    difficulty_id: i32,
    zone_key: String,
    listing_updated_at: DateTime<Utc>,
    listing_anchor_world: u16,
    member_slots: Vec<(usize, u64)>,
}

struct PreparedTomestoneCandidate {
    content_id: u64,
    priority: ActiveTomestoneFetchPriority,
    fetched_at: Option<DateTime<Utc>>,
    listing_updated_at: DateTime<Utc>,
    slot_index: usize,
    fflogs_info: &'static crate::fflogs::FFLogsEncounter,
    difficulty_id: i32,
    listing_anchor_world: u16,
}

fn prepare_tomestone_listing_batches(
    listings: &[QueriedListing],
    active_leases: &HashSet<TomestoneLeaseKey>,
) -> (Vec<TomestoneListingBatch>, Vec<u64>) {
    let mut batches = Vec::new();
    let mut all_member_ids = Vec::new();
    let mut seen_member_ids = HashSet::new();

    for container in listings {
        if !container.listing.high_end() {
            continue;
        }

        let Some(fflogs_info) = container.listing.fflogs_encounter() else {
            continue;
        };

        let difficulty_id = fflogs_info.difficulty_id.unwrap_or(0) as i32;
        let zone_key = crate::fflogs::make_zone_cache_key(fflogs_info.zone_id, difficulty_id);
        let slot_limit = crate::listings_render::active_member_slot_limit(&container.listing);
        let member_slots: Vec<(usize, u64)> = container
            .listing
            .member_content_ids
            .iter()
            .copied()
            .take(slot_limit)
            .enumerate()
            .filter_map(|(slot_index, id)| {
                if id <= 0
                    || matches!(
                        crate::listings_render::reconcile_slot_state(&container.listing, slot_index),
                        crate::listings_render::ReconciledSlotState::Empty
                    )
                {
                    return None;
                }
                let id = id as u64;
                (!active_leases.contains(&normalized_tomestone_lease_key(
                    id,
                    fflogs_info.zone_id,
                    difficulty_id,
                    fflogs_info.encounter_id,
                )))
                .then_some((slot_index, id))
            })
            .collect();

        if member_slots.is_empty() {
            continue;
        }

        for &(_, member_id) in &member_slots {
            if seen_member_ids.insert(member_id) {
                all_member_ids.push(member_id);
            }
        }

        batches.push(TomestoneListingBatch {
            fflogs_info,
            difficulty_id,
            zone_key,
            listing_updated_at: container.updated_at,
            listing_anchor_world: first_valid_listing_world(&container.listing),
            member_slots,
        });
    }

    (batches, all_member_ids)
}

fn prepare_tomestone_listings_needing_fetch(
    batches: Vec<TomestoneListingBatch>,
    parse_docs: &HashMap<u64, ParseCacheDoc>,
    final_failure_keys: &HashSet<(u64, u32, i32, u32)>,
    active_leases: &HashSet<TomestoneLeaseKey>,
    prioritized_content_ids: &HashSet<u64>,
    active_refresh_minutes: i64,
    now: DateTime<Utc>,
) -> (Vec<PreparedTomestoneCandidate>, Vec<u64>) {
    let mut raw_candidates = Vec::new();

    for batch in batches {
        for (slot_index, content_id) in batch.member_slots {
            let zone_cache = parse_docs
                .get(&content_id)
                .and_then(|doc| crate::fflogs::get_compatible_zone(&doc.zones, &batch.zone_key));
            let (is_due, fetched_at) = is_tomestone_encounter_due(
                zone_cache,
                batch.fflogs_info.encounter_id,
                batch.fflogs_info.secondary_encounter_id,
                active_refresh_minutes,
                now,
            );
            if !is_due {
                continue;
            }

            let failure_key = (
                content_id,
                batch.fflogs_info.zone_id,
                batch.difficulty_id,
                batch.fflogs_info.encounter_id,
            );
            let lease_key = normalized_tomestone_lease_key(
                content_id,
                batch.fflogs_info.zone_id,
                batch.difficulty_id,
                batch.fflogs_info.encounter_id,
            );
            if final_failure_keys.contains(&failure_key) || active_leases.contains(&lease_key) {
                continue;
            }

            let priority = if fetched_at.is_none() {
                ActiveTomestoneFetchPriority::MissingCache
            } else {
                ActiveTomestoneFetchPriority::RefreshDue
            };
            raw_candidates.push(PreparedTomestoneCandidate {
                content_id,
                priority,
                fetched_at,
                listing_updated_at: batch.listing_updated_at,
                slot_index,
                fflogs_info: batch.fflogs_info,
                difficulty_id: batch.difficulty_id,
                listing_anchor_world: batch.listing_anchor_world,
            });
        }
    }

    raw_candidates.sort_by_key(|candidate| {
        (
            !prioritized_content_ids.contains(&candidate.content_id),
            candidate.priority,
            candidate.fetched_at,
            Reverse(candidate.listing_updated_at),
            candidate.slot_index,
        )
    });

    let mut prepared = Vec::with_capacity(raw_candidates.len());
    let mut all_needing_player_ids = Vec::new();
    let mut seen_player_ids = HashSet::new();
    let mut seen_candidate_keys = HashSet::new();

    for candidate in raw_candidates {
        let lease_key = normalized_tomestone_lease_key(
            candidate.content_id,
            candidate.fflogs_info.zone_id,
            candidate.difficulty_id,
            candidate.fflogs_info.encounter_id,
        );
        if !seen_candidate_keys.insert(lease_key) {
            continue;
        }
        if seen_player_ids.insert(candidate.content_id) {
            all_needing_player_ids.push(candidate.content_id);
        }
        prepared.push(candidate);
    }

    (prepared, all_needing_player_ids)
}

pub(super) fn try_build_tomestone_job_from_player(
    player: &crate::player::Player,
    worker_region: Option<WorkerRegion>,
    listing_anchor_world: u16,
    fflogs_info: &crate::fflogs::FFLogsEncounter,
    difficulty_id: i32,
) -> Option<TomestoneJob> {
    let (server, region) = resolve_tomestone_player_server_and_region(player)?;

    if !should_dispatch_for_worker_region(worker_region, listing_anchor_world, &region) {
        return None;
    }

    Some(build_parse_job(
        player,
        server,
        region,
        fflogs_info,
        difficulty_id,
    ))
}

fn assemble_tomestone_jobs(
    prepared: Vec<PreparedTomestoneCandidate>,
    players: Vec<crate::player::Player>,
    limit: usize,
    worker_region: Option<WorkerRegion>,
) -> Vec<TomestoneJob> {
    let mut players_by_content_id = HashMap::with_capacity(players.len());
    for player in players {
        players_by_content_id
            .entry(player.content_id)
            .or_insert(player);
    }

    let mut jobs = Vec::with_capacity(limit.min(prepared.len()));
    for candidate in prepared {
        if jobs.len() >= limit {
            break;
        }

        let Some(player) = players_by_content_id.get(&candidate.content_id) else {
            continue;
        };

        if let Some(job) = try_build_tomestone_job_from_player(
            player,
            worker_region,
            candidate.listing_anchor_world,
            candidate.fflogs_info,
            candidate.difficulty_id,
        ) {
            jobs.push(job);
        }
    }

    jobs
}

pub async fn contribute_tomestone_jobs_handler(
    state: Arc<State>,
    headers: HeaderMap,
    remote_addr: Option<SocketAddr>,
    path_and_query: String,
) -> std::result::Result<warp::reply::Response, Infallible> {
    let guard_ctx = match authorize_jobs_request(
        &state,
        IngestEndpoint::ContributeTomestoneJobs,
        CapabilityScope::TomestoneJobs,
        &headers,
        remote_addr,
        &path_and_query,
    )
    .await
    {
        Ok(ctx) => ctx,
        Err(response) => return Ok(response),
    };

    let Some(lease_ttl) = TimeDelta::try_minutes(TOMESTONE_LEASE_TTL_MINUTES) else {
        return Ok(warp::reply::json(&Vec::<TomestoneJob>::new()).into_response());
    };

    let processor_kind = parse_processor_kind(
        &headers,
        TOMESTONE_PROCESSOR_KIND_HEADER,
        DEFAULT_TOMESTONE_PROCESSOR_KIND,
    );
    let worker_region = parse_worker_region(&headers, TOMESTONE_WORKER_REGION_HEADER);
    let limit = parse_jobs_limit(
        &headers,
        TOMESTONE_JOBS_LIMIT_HEADER,
        state.tomestone_jobs_limit,
    );
    let max_client_leases = state.tomestone_jobs_limit.saturating_mul(2);
    let now = Utc::now();

    let active_leases = {
        let leases = state.tomestone_job_leases.read().await;
        if count_active_client_leases(&leases, &guard_ctx.client_id, lease_ttl, now)
            >= max_client_leases
        {
            return Ok(warp::reply::json(&Vec::<TomestoneJob>::new()).into_response());
        }
        snapshot_active_leases(&leases, lease_ttl, now)
    };
    let prioritized_content_ids =
        snapshot_prioritized_content_ids(&state.plugin_priority_content_ids, now).await;

    let listings = match get_current_listings(state.collection()).await {
        Ok(l) => l,
        Err(_) => return Ok(warp::reply::json(&Vec::<TomestoneJob>::new()).into_response()),
    };

    let (batches, all_member_ids) = prepare_tomestone_listing_batches(&listings, &active_leases);
    if all_member_ids.is_empty() {
        return Ok(warp::reply::json(&Vec::<TomestoneJob>::new()).into_response());
    }

    let (parse_docs_res, failure_keys_res) = tokio::join!(
        get_parse_docs(state.parse_collection(), &all_member_ids),
        get_final_tomestone_failure_keys(
            state.tomestone_job_failure_collection(),
            &all_member_ids,
            &processor_kind,
        ),
    );
    let parse_docs = match parse_docs_res {
        Ok(docs) => docs,
        Err(error) => {
            tracing::warn!(error = ?error, "failed to batch load parse cache docs for Tomestone jobs");
            return Ok(warp::reply::json(&Vec::<TomestoneJob>::new()).into_response());
        }
    };
    let final_failure_keys = match failure_keys_res {
        Ok(keys) => keys,
        Err(error) => {
            tracing::warn!(
                error = ?error,
                processor_kind,
                "failed to batch load Tomestone job failure states"
            );
            HashSet::new()
        }
    };

    let (prepared, all_needing_player_ids) = prepare_tomestone_listings_needing_fetch(
        batches,
        &parse_docs,
        &final_failure_keys,
        &active_leases,
        &prioritized_content_ids,
        state.tomestone_active_refresh_minutes,
        now,
    );

    let mut jobs = if all_needing_player_ids.is_empty() {
        Vec::new()
    } else {
        match get_players_by_content_ids(state.players_collection(), &all_needing_player_ids).await
        {
            Ok(players) => assemble_tomestone_jobs(prepared, players, limit, worker_region),
            Err(error) => {
                tracing::warn!(error = ?error, "failed to batch load players for Tomestone jobs");
                Vec::new()
            }
        }
    };

    let lease_now = Utc::now();
    {
        let mut leases = state.tomestone_job_leases.write().await;
        leases.retain(|_, lease| (lease.leased_at + lease_ttl) > lease_now);

        let mut active_client_leases =
            count_active_client_leases(&leases, &guard_ctx.client_id, lease_ttl, lease_now);
        let mut seen = HashSet::new();
        let mut leased_jobs = Vec::with_capacity(jobs.len());

        for mut job in jobs {
            if active_client_leases >= max_client_leases {
                break;
            }

            let key = normalized_tomestone_lease_key(
                job.content_id,
                job.zone_id,
                job.difficulty_id,
                job.encounter_id,
            );
            if !seen.insert(key.clone()) || leases.contains_key(&key) {
                continue;
            }

            let lease_token = Uuid::new_v4().to_string();
            leases.insert(
                key,
                TomestoneLeaseEntry {
                    leased_at: lease_now,
                    client_id: guard_ctx.client_id.clone(),
                    lease_token: lease_token.clone(),
                    processor_kind: processor_kind.clone(),
                    secondary_encounter_id: job.secondary_encounter_id,
                },
            );
            active_client_leases += 1;
            job.lease_token = lease_token;
            leased_jobs.push(job);
        }

        jobs = leased_jobs;
    }

    let dispatched_in_batch = jobs.len() as u64;
    if dispatched_in_batch > 0 {
        let dispatched_total = state
            .tomestone_jobs_dispatched_total
            .fetch_add(dispatched_in_batch, AtomicOrdering::Relaxed)
            + dispatched_in_batch;
        tracing::debug!(
            batch_jobs = dispatched_in_batch,
            total_jobs_dispatched = dispatched_total,
            "tomestone jobs dispatched",
        );
    }

    Ok(warp::reply::json(&jobs).into_response())
}

fn effective_tomestone_progress_coverage(
    lease_key: &TomestoneLeaseKey,
    secondary_encounter_id: Option<u32>,
    res: &TomestoneResult,
) -> Vec<i32> {
    if let Some(ref coverage) = res.tomestone_queried_encounters {
        return coverage.clone();
    }

    if res.encounters.is_empty()
        && res.clear_counts.is_empty()
        && res.boss_percentages.is_empty()
        && res.phase_progress.is_empty()
    {
        let mut coverage = vec![lease_key.encounter_id as i32];
        if let Some(sec_id) = secondary_encounter_id {
            coverage.push(sec_id as i32);
        }
        coverage
    } else {
        Vec::new()
    }
}

pub(crate) async fn contribute_tomestone_results_handler_with_guard(
    state: Arc<State>,
    guard_ctx: GuardContext,
    results: Vec<TomestoneResult>,
) -> std::result::Result<warp::reply::Response, Infallible> {
    let submitted_results_total = results.len();
    if submitted_results_total > state.max_tomestone_results_batch_size {
        return Ok(payload_too_large_response(
            "too many Tomestone results in request",
        ));
    }

    let Some(lease_ttl) = TimeDelta::try_minutes(TOMESTONE_LEASE_TTL_MINUTES) else {
        return Ok(warp::reply::json(&ParseResultsResponse {
            status: "partial",
            submitted: submitted_results_total,
            accepted: 0,
            updated: 0,
            rejected: submitted_results_total,
        })
        .into_response());
    };
    let now = Utc::now();
    let mut accepted_results = Vec::with_capacity(submitted_results_total);
    let mut seen_results = HashSet::with_capacity(submitted_results_total);
    {
        let leases = state.tomestone_job_leases.read().await;
        for res in results {
            if !has_valid_parse_result_bounds(
                res.encounters.len(),
                res.boss_percentages.len(),
                res.clear_counts.len(),
                res.phase_progress.len(),
            ) {
                continue;
            }

            let key = normalized_tomestone_lease_key(
                res.content_id,
                res.zone_id,
                res.difficulty_id,
                res.encounter_id,
            );
            if !seen_results.insert((key.clone(), res.lease_token.clone())) {
                continue;
            }

            let Some(lease) = leases.get(&key) else {
                continue;
            };
            if !lease_matches(
                Some(lease),
                &guard_ctx.client_id,
                &res.lease_token,
                lease_ttl,
                now,
            ) {
                continue;
            }
            accepted_results.push((key, lease.secondary_encounter_id, res));
        }
    }

    let accepted_results_total = accepted_results.len();
    let mut upsert_items = Vec::with_capacity(accepted_results_total);
    let mut lease_meta = Vec::with_capacity(accepted_results_total);

    for (lease_key, secondary_encounter_id, res) in accepted_results {
        let zone_key = crate::fflogs::make_zone_cache_key(res.zone_id, res.difficulty_id);
        let content_id = res.content_id;
        let progress_coverage =
            effective_tomestone_progress_coverage(&lease_key, secondary_encounter_id, &res);
        let lease_token = res.lease_token;
        let zone_cache = zone_cache_from_fields(
            ParseResultFields {
                encounters: res.encounters,
                boss_percentages: res.boss_percentages,
                clear_counts: res.clear_counts,
                phase_progress: res.phase_progress,
                is_hidden: false,
                is_fflogs_hidden: false,
                is_estimated: false,
                matched_server: res.matched_server,
                source_kind: res.source_kind,
            },
            now,
        );

        upsert_items.push(crate::mongo::ZoneCacheUpsertItem {
            content_id,
            zone_key: zone_key.clone(),
            zone_cache,
            progress_coverage: Some(progress_coverage),
            fflogs_coverage: None,
            provider: ParseCacheProvider::Tomestone,
        });
        lease_meta.push((lease_key, lease_token, content_id, zone_key));
    }

    let mut success_count = 0usize;
    let mut committed_leases = Vec::with_capacity(accepted_results_total);
    let mut clear_filters = Vec::with_capacity(accepted_results_total);
    let mut write_failed = false;

    match crate::mongo::upsert_zone_caches_batch(state.parse_collection(), &upsert_items).await {
        Ok(summary) => {
            for failure in &summary.failures {
                if let Some((_, _, content_id, zone_key)) = lease_meta.get(failure.item_index) {
                    tracing::warn!(
                        content_id,
                        zone_key,
                        code = failure.code,
                        error = %failure.errmsg,
                        "failed to persist Tomestone zone cache result"
                    );
                }
            }

            if let Some(wc_err) = summary.write_concern_error.as_deref() {
                write_failed = true;
                tracing::warn!(
                    accepted_results_total,
                    error = wc_err,
                    "writeConcernError while persisting Tomestone zone cache results"
                );
            } else {
                for (idx, (lease_key, lease_token, _, _)) in lease_meta.into_iter().enumerate() {
                    if summary.succeeded_indices.contains(&idx) {
                        success_count += 1;
                        clear_filters.push(tomestone_failure_state_clear_filter(
                            lease_key.content_id,
                            lease_key.zone_id,
                            lease_key.difficulty_id,
                            lease_key.encounter_id,
                        ));
                        committed_leases.push((lease_key, lease_token));
                    }
                }

                if accepted_results_total > 0 && success_count < accepted_results_total {
                    write_failed = true;
                }
            }

            if !clear_filters.is_empty() {
                if let Err(error) = clear_tomestone_failure_states_batch(
                    state.tomestone_job_failure_collection(),
                    &clear_filters,
                )
                .await
                {
                    tracing::warn!(
                        count = clear_filters.len(),
                        error = ?error,
                        "failed to batch clear Tomestone job failure state after commit"
                    );
                }
            }
        }
        Err(error) => {
            write_failed = true;
            tracing::warn!(
                accepted_results_total,
                error = ?error,
                "failed to batch persist Tomestone zone cache results"
            );
        }
    }

    if !committed_leases.is_empty() {
        let mut leases = state.tomestone_job_leases.write().await;
        release_committed_leases(&mut leases, &committed_leases, &guard_ctx.client_id);
    }

    if accepted_results_total > 0 {
        let results_total = state
            .tomestone_results_received_total
            .fetch_add(accepted_results_total as u64, AtomicOrdering::Relaxed)
            + accepted_results_total as u64;
        tracing::debug!(
            accepted_results_total,
            submitted_results_total,
            success_count,
            results_total,
            "tomestone results processed",
        );
    }
    if success_count > 0 {
        state.notify_listings_changed(success_count);
    }

    let rejected_results_total = submitted_results_total.saturating_sub(accepted_results_total);
    if rejected_results_total > 0 {
        state
            .tomestone_results_rejected_total
            .fetch_add(rejected_results_total as u64, AtomicOrdering::Relaxed);
    }

    Ok(parse_results_response(
        write_failed,
        submitted_results_total,
        accepted_results_total,
        success_count,
        rejected_results_total,
    ))
}

pub(crate) async fn contribute_tomestone_leases_abandon_handler_with_guard(
    state: Arc<State>,
    headers: HeaderMap,
    guard_ctx: GuardContext,
    abandoned_leases: Vec<AbandonTomestoneLease>,
) -> std::result::Result<warp::reply::Response, Infallible> {
    let submitted_total = abandoned_leases.len();
    if submitted_total > state.max_tomestone_results_batch_size {
        return Ok(payload_too_large_response(
            "too many Tomestone lease abandons in request",
        ));
    }

    let Some(lease_ttl) = TimeDelta::try_minutes(TOMESTONE_LEASE_TTL_MINUTES) else {
        return Ok(warp::reply::json(&ParseLeaseAbandonResponse {
            status: "partial",
            submitted: submitted_total,
            released: 0,
            rejected: submitted_total,
        })
        .into_response());
    };
    let now = Utc::now();
    let request_processor_kind = parse_processor_kind(
        &headers,
        TOMESTONE_PROCESSOR_KIND_HEADER,
        DEFAULT_TOMESTONE_PROCESSOR_KIND,
    );
    let validation = {
        let leases = state.tomestone_job_leases.read().await;
        validate_abandoned_tomestone_leases(
            &leases,
            abandoned_leases,
            &guard_ctx.client_id,
            &request_processor_kind,
            lease_ttl,
            now,
        )
    };

    match record_tomestone_failure_states_batch(
        state.tomestone_job_failure_collection(),
        &validation.failure_states,
        state.tomestone_non_fetch_failure_abandon_threshold,
    )
    .await
    {
        Ok(summary) => {
            if !summary.failures.is_empty() {
                tracing::warn!(
                    failed = summary.failures.len(),
                    "failed to batch record some Tomestone job failure states"
                );
            }
        }
        Err(error) => {
            tracing::warn!(
                error = ?error,
                count = validation.failure_states.len(),
                "failed to batch record Tomestone job failure states"
            );
        }
    }

    let released_total = {
        let mut leases = state.tomestone_job_leases.write().await;
        release_valid_abandoned_leases(&mut leases, &validation.accepted, lease_ttl, now)
    };
    let rejected_total =
        validation.rejected_total + validation.accepted.len().saturating_sub(released_total);
    let reasons = validation.reasons;

    if released_total > 0 {
        state
            .tomestone_leases_abandoned_total
            .fetch_add(released_total as u64, AtomicOrdering::Relaxed);
        tracing::debug!(
            client_id = guard_ctx.client_id,
            submitted_total,
            released_total,
            rejected_total,
            reasons = ?reasons,
            "tomestone lease abandon processed"
        );
    }

    if rejected_total > 0 {
        state
            .tomestone_leases_abandon_rejected_total
            .fetch_add(rejected_total as u64, AtomicOrdering::Relaxed);
    }

    let status = if rejected_total == 0 { "ok" } else { "partial" };
    Ok(warp::reply::json(&ParseLeaseAbandonResponse {
        status,
        submitted: submitted_total,
        released: released_total,
        rejected: rejected_total,
    })
    .into_response())
}

#[cfg(test)]
#[path = "tomestone_ingest/tests.rs"]
mod tests;
