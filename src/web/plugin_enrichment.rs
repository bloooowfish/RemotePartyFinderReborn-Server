use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::{atomic::Ordering as AtomicOrdering, Arc},
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use futures_util::TryStreamExt;
use mongodb::{
    bson::{doc, Document},
    options::FindOptions,
    Collection,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use warp::Reply;

use super::fflogs_ingest::{
    get_final_failure_keys, is_fflogs_zone_cache_due, normalized_lease_key,
    try_build_fflogs_job_from_player, ParseJob,
};
use super::ingest_guard::GuardContext;
use super::parse_ingest_common::{
    count_active_client_leases, parse_worker_region_str, payload_too_large_response,
    record_prioritized_content_ids, snapshot_active_leases, WorkerRegion,
};
use super::tomestone_ingest::{
    get_final_tomestone_failure_keys, is_tomestone_encounter_due, normalized_tomestone_lease_key,
    try_build_tomestone_job_from_player, TomestoneJob,
};
use super::{
    FflogsLeaseEntry, State, TomestoneLeaseEntry, FFLOGS_LEASE_TTL_MINUTES,
    TOMESTONE_LEASE_TTL_MINUTES,
};
use crate::fflogs::FFLogsEncounter;
use crate::listing_container::ListingContainer;
use crate::listings_render::{
    bounded_listing_lookup_result, is_known_member_name, lookup_fflogs_displays,
    should_lookup_member_fflogs_displays, ParseDisplay, ProgressDisplay,
    LISTINGS_PARSE_DOC_LOOKUP_TIMEOUT, LISTINGS_PLAYER_LOOKUP_TIMEOUT,
};
use crate::listings_snapshot::{
    reconcile_parse_and_progress, ApiParseDisplay, ApiProgressDisplay,
};
use crate::mongo::{content_id_to_i64, get_parse_docs, get_players_by_content_ids, ParseCacheDoc};
use crate::player::Player;

const MAX_LISTINGS_ENRICHMENT_ITEMS: usize = 60;
const MAX_PARTY_ENRICHMENT_MEMBERS: usize = 48;
const MAX_SELF_LEASE_TOMESTONE_JOBS: usize = 8;
const PLUGIN_PRIORITY_TTL_SECONDS: i64 = 120;
const PARTY_ENRICHMENT_RETRY_AFTER_MS: u64 = 2000;
const PLUGIN_WORKER_PROCESSOR_KIND: &str = "dalamud_plugin_worker";
const LISTINGS_MEMBER_IDS_PROJECTION_TIMEOUT: Duration = Duration::from_millis(1_500);

#[derive(Debug, Deserialize)]
pub struct ListingsEnrichmentRequest {
    #[serde(default)]
    pub items: Vec<ListingsEnrichmentItem>,
}

#[derive(Debug, Deserialize)]
pub struct ListingsEnrichmentItem {
    pub listing_id: u64,
    pub raw_duty: u16,
    #[serde(default)]
    pub leader_content_id: u64,
    #[serde(default)]
    pub leader_name: String,
    #[serde(default)]
    pub leader_home_world: u16,
}

#[derive(Debug, Serialize)]
pub struct ListingsEnrichmentResponse {
    pub results: Vec<ListingsEnrichmentResultItem>,
}

#[derive(Debug, Serialize)]
pub struct ListingsEnrichmentResultItem {
    pub listing_id: u64,
    pub zone_id: u32,
    pub difficulty_id: i32,
    pub leader_parse: ApiParseDisplay,
    pub leader_progress: ApiProgressDisplay,
    pub cached_member_count: usize,
}

#[derive(Debug, Deserialize)]
pub struct PartyEnrichmentRequest {
    pub listing_id: u64,
    pub raw_duty: u16,
    #[serde(default)]
    pub anchor_world: u16,
    #[serde(default)]
    pub member_content_ids: Vec<u64>,
    #[serde(default)]
    pub known_members: Vec<KnownMemberInput>,
    #[serde(default)]
    pub allow_self_lease_fflogs: bool,
    #[serde(default)]
    pub allow_self_lease_tomestone: bool,
    #[serde(default)]
    pub worker_region: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct KnownMemberInput {
    pub content_id: u64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub home_world: u16,
}

#[derive(Debug, Serialize)]
pub struct PartyEnrichmentMember {
    pub content_id: u64,
    pub name: String,
    pub home_world: u16,
    pub parse: ApiParseDisplay,
    pub progress: ApiProgressDisplay,
    pub state: &'static str,
}

#[derive(Debug, Serialize)]
pub struct PartyEnrichmentResponse {
    pub listing_id: u64,
    pub zone_id: u32,
    pub difficulty_id: i32,
    pub members: Vec<PartyEnrichmentMember>,
    pub self_lease_fflogs_jobs: Vec<ParseJob>,
    pub self_lease_tomestone_jobs: Vec<TomestoneJob>,
    pub retry_after_ms: u64,
}

async fn get_listing_member_ids(
    collection: Collection<ListingContainer>,
    listing_ids: &[u64],
) -> anyhow::Result<HashMap<u64, Vec<u64>>> {
    let ids_i64: Vec<i64> = listing_ids
        .iter()
        .copied()
        .filter(|&id| id != 0)
        .filter_map(content_id_to_i64)
        .collect();
    if ids_i64.is_empty() {
        return Ok(HashMap::new());
    }

    let now = Utc::now();
    let options = FindOptions::builder()
        .projection(doc! {
            "_id": 0,
            "listing.id": 1,
            "listing.member_content_ids": 1,
        })
        .build();
    let cursor = collection
        .clone_with_type::<Document>()
        .find(
            doc! {
                "listing.id": { "$in": ids_i64 },
                "expires_at": { "$gte": mongodb::bson::DateTime::from_chrono(now) },
            },
            Some(options),
        )
        .await?;

    let docs = cursor.try_collect::<Vec<Document>>().await?;
    let mut member_ids_by_listing = HashMap::with_capacity(docs.len());

    for doc in docs {
        let Ok(listing_doc) = doc.get_document("listing") else {
            continue;
        };
        let Some(listing_id) = listing_doc
            .get("id")
            .and_then(|v| v.as_i64())
            .and_then(|v| u64::try_from(v).ok())
        else {
            continue;
        };

        let mut seen = HashSet::new();
        let mut member_ids = Vec::new();
        if let Ok(raw_members) = listing_doc.get_array("member_content_ids") {
            for val in raw_members {
                if let Some(cid) = val.as_i64().and_then(|v| u64::try_from(v).ok()) {
                    if cid != 0 && seen.insert(cid) {
                        member_ids.push(cid);
                    }
                }
            }
        }
        member_ids_by_listing.insert(listing_id, member_ids);
    }

    Ok(member_ids_by_listing)
}

fn build_listings_enrichment_results(
    mapped_items: &[(&ListingsEnrichmentItem, &'static FFLogsEncounter)],
    parse_docs: &HashMap<u64, ParseCacheDoc>,
    listing_member_ids: &HashMap<u64, Vec<u64>>,
) -> Vec<ListingsEnrichmentResultItem> {
    let mut results = Vec::with_capacity(mapped_items.len());
    for &(item, fflogs_info) in mapped_items {
        let difficulty_id = fflogs_info.difficulty_id.unwrap_or(0) as i32;
        let zone_key = crate::fflogs::make_zone_cache_key(fflogs_info.zone_id, difficulty_id);

        let (raw_parse, raw_progress) =
            if item.leader_home_world != 0 && is_known_member_name(&item.leader_name) {
                lookup_fflogs_displays(
                    parse_docs,
                    item.leader_content_id,
                    fflogs_info.zone_id,
                    &zone_key,
                    fflogs_info.encounter_id,
                    fflogs_info.secondary_encounter_id,
                )
            } else {
                (ParseDisplay::none(), ProgressDisplay::default())
            };
        let (leader_parse, leader_progress) =
            reconcile_parse_and_progress(raw_parse, raw_progress);

        let cached_member_count = listing_member_ids
            .get(&item.listing_id)
            .map(|member_ids| {
                member_ids
                    .iter()
                    .filter(|cid| {
                        parse_docs
                            .get(cid)
                            .and_then(|doc| crate::fflogs::get_compatible_zone(&doc.zones, &zone_key))
                            .is_some()
                    })
                    .count()
            })
            .unwrap_or(0);

        results.push(ListingsEnrichmentResultItem {
            listing_id: item.listing_id,
            zone_id: fflogs_info.zone_id,
            difficulty_id,
            leader_parse,
            leader_progress,
            cached_member_count,
        });
    }
    results
}

pub(super) async fn listings_enrichment_handler_with_guard(
    state: Arc<State>,
    _guard_ctx: GuardContext,
    req: ListingsEnrichmentRequest,
) -> std::result::Result<warp::reply::Response, Infallible> {
    if req.items.len() > MAX_LISTINGS_ENRICHMENT_ITEMS {
        return Ok(payload_too_large_response(
            "too many items in listings enrichment request",
        ));
    }

    let mapped_items: Vec<(&ListingsEnrichmentItem, &'static FFLogsEncounter)> = req
        .items
        .iter()
        .filter_map(|item| {
            if item.leader_content_id == 0 {
                return None;
            }
            crate::fflogs::get_fflogs_encounter(item.raw_duty).map(|info| (item, info))
        })
        .collect();

    if mapped_items.is_empty() {
        return Ok(warp::reply::json(&ListingsEnrichmentResponse {
            results: Vec::new(),
        })
        .into_response());
    }

    let mut unique_leader_ids = Vec::new();
    let mut queried_leader_ids = HashSet::new();
    let mut unique_listing_ids = Vec::new();
    let mut seen_listing_ids = HashSet::new();

    for &(item, _) in &mapped_items {
        if item.leader_home_world != 0
            && is_known_member_name(&item.leader_name)
            && queried_leader_ids.insert(item.leader_content_id)
        {
            unique_leader_ids.push(item.leader_content_id);
        }
        if item.listing_id != 0 && seen_listing_ids.insert(item.listing_id) {
            unique_listing_ids.push(item.listing_id);
        }
    }

    let (mut parse_docs, listing_member_ids) = tokio::join!(
        async {
            if unique_leader_ids.is_empty() {
                HashMap::new()
            } else {
                bounded_listing_lookup_result(
                    "plugin listings parse docs",
                    LISTINGS_PARSE_DOC_LOOKUP_TIMEOUT,
                    get_parse_docs(state.parse_collection(), &unique_leader_ids),
                )
                .await
                .unwrap_or_default()
            }
        },
        async {
            if unique_listing_ids.is_empty() {
                HashMap::new()
            } else {
                bounded_listing_lookup_result(
                    "plugin listings member ids",
                    LISTINGS_MEMBER_IDS_PROJECTION_TIMEOUT,
                    get_listing_member_ids(state.collection(), &unique_listing_ids),
                )
                .await
                .unwrap_or_default()
            }
        }
    );

    let mut extra_member_ids = Vec::new();
    let mut seen_extra_member_ids = HashSet::new();
    for member_ids in listing_member_ids.values() {
        for &cid in member_ids {
            if !queried_leader_ids.contains(&cid) && seen_extra_member_ids.insert(cid) {
                extra_member_ids.push(cid);
            }
        }
    }

    if !extra_member_ids.is_empty() {
        let extra_docs = bounded_listing_lookup_result(
            "plugin listings member parse docs",
            LISTINGS_PARSE_DOC_LOOKUP_TIMEOUT,
            get_parse_docs(state.parse_collection(), &extra_member_ids),
        )
        .await
        .unwrap_or_default();
        parse_docs.extend(extra_docs);
    }

    let results = build_listings_enrichment_results(&mapped_items, &parse_docs, &listing_member_ids);
    Ok(warp::reply::json(&ListingsEnrichmentResponse { results }).into_response())
}

fn dedupe_nonzero_member_ids(member_content_ids: &[u64]) -> Vec<u64> {
    let mut unique = Vec::with_capacity(member_content_ids.len());
    let mut seen = HashSet::with_capacity(member_content_ids.len());
    for &cid in member_content_ids {
        if cid != 0 && seen.insert(cid) {
            unique.push(cid);
        }
    }
    unique
}

fn resolve_party_member_identity(
    content_id: u64,
    players: &HashMap<u64, Player>,
    known_members: &HashMap<u64, &KnownMemberInput>,
    now: DateTime<Utc>,
) -> Option<Player> {
    if let Some(player) = players.get(&content_id) {
        if should_lookup_member_fflogs_displays(player) {
            return Some(player.clone());
        }
    }

    if let Some(known) = known_members.get(&content_id) {
        if known.home_world != 0 && is_known_member_name(&known.name) {
            return Some(Player {
                content_id,
                name: known.name.trim().to_string(),
                home_world: known.home_world,
                current_world: known.home_world,
                last_seen: now,
                seen_count: 0,
                account_id: "-1".to_string(),
            });
        }
    }

    None
}

fn empty_api_parse_and_progress() -> (ApiParseDisplay, ApiProgressDisplay) {
    reconcile_parse_and_progress(ParseDisplay::none(), ProgressDisplay::default())
}

struct PreparedMemberEvaluation<'a> {
    content_id: u64,
    player: Option<Player>,
    parse: ApiParseDisplay,
    progress: ApiProgressDisplay,
    zone_cache: Option<&'a crate::mongo::ZoneCache>,
    is_cached: bool,
}

#[allow(clippy::too_many_arguments)]
async fn process_fflogs_party_enrichment(
    state: &State,
    client_id: &str,
    fflogs_info: &FFLogsEncounter,
    difficulty_id: i32,
    anchor_world: u16,
    worker_region: Option<WorkerRegion>,
    allow_self_lease: bool,
    evaluations: &[PreparedMemberEvaluation<'_>],
    final_failure_keys: &HashSet<(u64, u32, i32)>,
    now: DateTime<Utc>,
) -> (Vec<ParseJob>, HashSet<u64>, Vec<u64>) {
    let mut self_lease_jobs = Vec::new();
    let mut loading_ids = HashSet::new();
    let mut priority_ids = Vec::new();

    let Some(lease_ttl) = TimeDelta::try_minutes(FFLOGS_LEASE_TTL_MINUTES) else {
        return (self_lease_jobs, loading_ids, priority_ids);
    };

    if allow_self_lease {
        let mut leases = state.fflogs_job_leases.write().await;
        leases.retain(|_, lease| (lease.leased_at + lease_ttl) > now);
        let mut active_client_leases =
            count_active_client_leases(&leases, client_id, lease_ttl, now);

        for eval in evaluations {
            let Some(player) = eval.player.as_ref() else {
                continue;
            };
            let lease_key = normalized_lease_key(eval.content_id, fflogs_info.zone_id, difficulty_id);
            let due = is_fflogs_zone_cache_due(
                eval.zone_cache,
                state.fflogs_hidden_cache_ttl_hours,
                state.fflogs_active_parse_refresh_minutes,
                now,
            );
            if !due {
                if leases.contains_key(&lease_key) {
                    loading_ids.insert(eval.content_id);
                }
                continue;
            }
            if leases.contains_key(&lease_key) {
                loading_ids.insert(eval.content_id);
                continue;
            }
            if final_failure_keys.contains(&(eval.content_id, fflogs_info.zone_id, difficulty_id)) {
                continue;
            }

            let built_job = if active_client_leases < state.fflogs_jobs_limit {
                try_build_fflogs_job_from_player(
                    player,
                    worker_region,
                    anchor_world,
                    fflogs_info,
                    difficulty_id,
                )
            } else {
                None
            };

            if let Some(mut job) = built_job {
                let lease_token = Uuid::new_v4().to_string();
                leases.insert(
                    lease_key,
                    FflogsLeaseEntry {
                        leased_at: now,
                        client_id: client_id.to_string(),
                        lease_token: lease_token.clone(),
                        processor_kind: PLUGIN_WORKER_PROCESSOR_KIND.to_string(),
                        encounter_id: Some(job.encounter_id),
                        secondary_encounter_id: job.secondary_encounter_id,
                    },
                );
                active_client_leases += 1;
                job.lease_token = lease_token;
                self_lease_jobs.push(job);
                loading_ids.insert(eval.content_id);
            } else {
                priority_ids.push(eval.content_id);
                loading_ids.insert(eval.content_id);
            }
        }
    } else {
        let active_leases = {
            let leases = state.fflogs_job_leases.read().await;
            snapshot_active_leases(&leases, lease_ttl, now)
        };

        for eval in evaluations {
            if eval.player.is_none() {
                continue;
            }
            let lease_key = normalized_lease_key(eval.content_id, fflogs_info.zone_id, difficulty_id);
            let due = is_fflogs_zone_cache_due(
                eval.zone_cache,
                state.fflogs_hidden_cache_ttl_hours,
                state.fflogs_active_parse_refresh_minutes,
                now,
            );
            if active_leases.contains(&lease_key) {
                loading_ids.insert(eval.content_id);
                continue;
            }
            if due
                && !final_failure_keys.contains(&(eval.content_id, fflogs_info.zone_id, difficulty_id))
            {
                priority_ids.push(eval.content_id);
                loading_ids.insert(eval.content_id);
            }
        }
    }

    (self_lease_jobs, loading_ids, priority_ids)
}

#[allow(clippy::too_many_arguments)]
async fn process_tomestone_party_enrichment(
    state: &State,
    client_id: &str,
    fflogs_info: &FFLogsEncounter,
    difficulty_id: i32,
    anchor_world: u16,
    worker_region: Option<WorkerRegion>,
    allow_self_lease: bool,
    evaluations: &[PreparedMemberEvaluation<'_>],
    final_failure_keys: &HashSet<(u64, u32, i32, u32)>,
    now: DateTime<Utc>,
) -> (Vec<TomestoneJob>, HashSet<u64>, Vec<u64>) {
    let mut self_lease_jobs = Vec::new();
    let mut loading_ids = HashSet::new();
    let mut priority_ids = Vec::new();

    if fflogs_info.tomestone.is_none() {
        return (self_lease_jobs, loading_ids, priority_ids);
    }

    let Some(lease_ttl) = TimeDelta::try_minutes(TOMESTONE_LEASE_TTL_MINUTES) else {
        return (self_lease_jobs, loading_ids, priority_ids);
    };

    if allow_self_lease {
        let mut leases = state.tomestone_job_leases.write().await;
        leases.retain(|_, lease| (lease.leased_at + lease_ttl) > now);
        let mut active_client_leases =
            count_active_client_leases(&leases, client_id, lease_ttl, now);

        for eval in evaluations {
            let Some(player) = eval.player.as_ref() else {
                continue;
            };
            let lease_key = normalized_tomestone_lease_key(
                eval.content_id,
                fflogs_info.zone_id,
                difficulty_id,
                fflogs_info.encounter_id,
            );
            let (due, _) = is_tomestone_encounter_due(
                eval.zone_cache,
                fflogs_info.encounter_id,
                fflogs_info.secondary_encounter_id,
                state.tomestone_active_refresh_minutes,
                now,
            );
            if !due {
                if leases.contains_key(&lease_key) {
                    loading_ids.insert(eval.content_id);
                }
                continue;
            }
            if leases.contains_key(&lease_key) {
                loading_ids.insert(eval.content_id);
                continue;
            }
            if final_failure_keys.contains(&(
                eval.content_id,
                fflogs_info.zone_id,
                difficulty_id,
                fflogs_info.encounter_id,
            )) {
                continue;
            }

            let built_job = if self_lease_jobs.len() < MAX_SELF_LEASE_TOMESTONE_JOBS
                && active_client_leases < state.tomestone_jobs_limit
            {
                try_build_tomestone_job_from_player(
                    player,
                    worker_region,
                    anchor_world,
                    fflogs_info,
                    difficulty_id,
                )
            } else {
                None
            };

            if let Some(mut job) = built_job {
                let lease_token = Uuid::new_v4().to_string();
                leases.insert(
                    lease_key,
                    TomestoneLeaseEntry {
                        leased_at: now,
                        client_id: client_id.to_string(),
                        lease_token: lease_token.clone(),
                        processor_kind: PLUGIN_WORKER_PROCESSOR_KIND.to_string(),
                        secondary_encounter_id: job.secondary_encounter_id,
                    },
                );
                active_client_leases += 1;
                job.lease_token = lease_token;
                self_lease_jobs.push(job);
                loading_ids.insert(eval.content_id);
            } else {
                priority_ids.push(eval.content_id);
                loading_ids.insert(eval.content_id);
            }
        }
    } else {
        let active_leases = {
            let leases = state.tomestone_job_leases.read().await;
            snapshot_active_leases(&leases, lease_ttl, now)
        };

        for eval in evaluations {
            if eval.player.is_none() {
                continue;
            }
            let lease_key = normalized_tomestone_lease_key(
                eval.content_id,
                fflogs_info.zone_id,
                difficulty_id,
                fflogs_info.encounter_id,
            );
            let (due, _) = is_tomestone_encounter_due(
                eval.zone_cache,
                fflogs_info.encounter_id,
                fflogs_info.secondary_encounter_id,
                state.tomestone_active_refresh_minutes,
                now,
            );
            if active_leases.contains(&lease_key) {
                loading_ids.insert(eval.content_id);
                continue;
            }
            if due
                && !final_failure_keys.contains(&(
                    eval.content_id,
                    fflogs_info.zone_id,
                    difficulty_id,
                    fflogs_info.encounter_id,
                ))
            {
                priority_ids.push(eval.content_id);
                loading_ids.insert(eval.content_id);
            }
        }
    }

    (self_lease_jobs, loading_ids, priority_ids)
}

#[allow(clippy::too_many_arguments)]
async fn build_party_enrichment_response(
    state: &State,
    client_id: &str,
    req: &PartyEnrichmentRequest,
    unique_member_ids: &[u64],
    fflogs_info: Option<&'static FFLogsEncounter>,
    players: &HashMap<u64, Player>,
    parse_docs: &HashMap<u64, ParseCacheDoc>,
    final_fflogs_failures: &HashSet<(u64, u32, i32)>,
    final_tomestone_failures: &HashSet<(u64, u32, i32, u32)>,
    now: DateTime<Utc>,
) -> PartyEnrichmentResponse {
    let zone_id = fflogs_info.map(|info| info.zone_id).unwrap_or(0);
    let difficulty_id = fflogs_info.and_then(|info| info.difficulty_id).unwrap_or(0) as i32;
    let zone_key = crate::fflogs::make_zone_cache_key(zone_id, difficulty_id);
    let worker_region = req
        .worker_region
        .as_deref()
        .and_then(parse_worker_region_str);

    let mut known_members_by_id: HashMap<u64, &KnownMemberInput> =
        HashMap::with_capacity(req.known_members.len());
    for known in &req.known_members {
        if known.content_id != 0 {
            known_members_by_id.entry(known.content_id).or_insert(known);
        }
    }

    let mut evaluations = Vec::with_capacity(unique_member_ids.len());
    for &cid in unique_member_ids {
        let player = resolve_party_member_identity(cid, players, &known_members_by_id, now);
        match (&player, fflogs_info) {
            (Some(_), Some(info)) => {
                let zone_cache = parse_docs
                    .get(&cid)
                    .and_then(|doc| crate::fflogs::get_compatible_zone(&doc.zones, &zone_key));
                let (raw_parse, raw_progress) = lookup_fflogs_displays(
                    parse_docs,
                    cid,
                    info.zone_id,
                    &zone_key,
                    info.encounter_id,
                    info.secondary_encounter_id,
                );
                let (parse, progress) = reconcile_parse_and_progress(raw_parse, raw_progress);
                let has_parse =
                    parse.primary_percentile.is_some() || parse.secondary_percentile.is_some();
                let has_progress = progress.final_boss_percentage.is_some()
                    || progress.final_clear_count.is_some()
                    || !progress.phase_progress.is_empty();
                let is_cached =
                    zone_cache.is_some() && (has_parse || has_progress || parse.hidden);

                evaluations.push(PreparedMemberEvaluation {
                    content_id: cid,
                    player,
                    parse,
                    progress,
                    zone_cache,
                    is_cached,
                });
            }
            _ => {
                let (parse, progress) = empty_api_parse_and_progress();
                evaluations.push(PreparedMemberEvaluation {
                    content_id: cid,
                    player,
                    parse,
                    progress,
                    zone_cache: None,
                    is_cached: false,
                });
            }
        }
    }

    let (self_lease_fflogs_jobs, fflogs_loading_ids, fflogs_priority_ids, self_lease_tomestone_jobs, tomestone_loading_ids, tomestone_priority_ids) =
        if let Some(info) = fflogs_info {
            let (ff_jobs, ff_loading, ff_priority) = process_fflogs_party_enrichment(
                state,
                client_id,
                info,
                difficulty_id,
                req.anchor_world,
                worker_region,
                req.allow_self_lease_fflogs,
                &evaluations,
                final_fflogs_failures,
                now,
            )
            .await;

            let (ts_jobs, ts_loading, ts_priority) = process_tomestone_party_enrichment(
                state,
                client_id,
                info,
                difficulty_id,
                req.anchor_world,
                worker_region,
                req.allow_self_lease_tomestone,
                &evaluations,
                final_tomestone_failures,
                now,
            )
            .await;

            (
                ff_jobs,
                ff_loading,
                ff_priority,
                ts_jobs,
                ts_loading,
                ts_priority,
            )
        } else {
            (
                Vec::new(),
                HashSet::new(),
                Vec::new(),
                Vec::new(),
                HashSet::new(),
                Vec::new(),
            )
        };

    if !self_lease_fflogs_jobs.is_empty() {
        state
            .fflogs_jobs_dispatched_total
            .fetch_add(self_lease_fflogs_jobs.len() as u64, AtomicOrdering::Relaxed);
    }
    if !self_lease_tomestone_jobs.is_empty() {
        state
            .tomestone_jobs_dispatched_total
            .fetch_add(self_lease_tomestone_jobs.len() as u64, AtomicOrdering::Relaxed);
    }

    if !fflogs_priority_ids.is_empty() || !tomestone_priority_ids.is_empty() {
        let mut combined_priority_ids =
            Vec::with_capacity(fflogs_priority_ids.len() + tomestone_priority_ids.len());
        combined_priority_ids.extend(fflogs_priority_ids);
        combined_priority_ids.extend(tomestone_priority_ids);
        if let Some(ttl) = TimeDelta::try_seconds(PLUGIN_PRIORITY_TTL_SECONDS) {
            record_prioritized_content_ids(
                &state.plugin_priority_content_ids,
                &combined_priority_ids,
                now,
                ttl,
            )
            .await;
        }
    }

    let members = evaluations
        .into_iter()
        .map(|eval| match eval.player {
            None => PartyEnrichmentMember {
                content_id: eval.content_id,
                name: String::new(),
                home_world: 0,
                parse: eval.parse,
                progress: eval.progress,
                state: "unresolved",
            },
            Some(player) => {
                let member_state = if fflogs_info.is_none() {
                    "none"
                } else if eval.is_cached {
                    "cached"
                } else if fflogs_loading_ids.contains(&eval.content_id)
                    || tomestone_loading_ids.contains(&eval.content_id)
                {
                    "loading"
                } else {
                    "none"
                };

                PartyEnrichmentMember {
                    content_id: eval.content_id,
                    name: player.name,
                    home_world: player.home_world,
                    parse: eval.parse,
                    progress: eval.progress,
                    state: member_state,
                }
            }
        })
        .collect();

    PartyEnrichmentResponse {
        listing_id: req.listing_id,
        zone_id,
        difficulty_id,
        members,
        self_lease_fflogs_jobs,
        self_lease_tomestone_jobs,
        retry_after_ms: PARTY_ENRICHMENT_RETRY_AFTER_MS,
    }
}

pub(super) async fn party_enrichment_handler_with_guard(
    state: Arc<State>,
    guard_ctx: GuardContext,
    req: PartyEnrichmentRequest,
) -> std::result::Result<warp::reply::Response, Infallible> {
    if req.member_content_ids.len() > MAX_PARTY_ENRICHMENT_MEMBERS
        || req.known_members.len() > MAX_PARTY_ENRICHMENT_MEMBERS
    {
        return Ok(payload_too_large_response(
            "too many members in party enrichment request",
        ));
    }

    let fflogs_info = crate::fflogs::get_fflogs_encounter(req.raw_duty);
    let unique_member_ids = dedupe_nonzero_member_ids(&req.member_content_ids);
    if unique_member_ids.is_empty() {
        let response = PartyEnrichmentResponse {
            listing_id: req.listing_id,
            zone_id: fflogs_info.map(|info| info.zone_id).unwrap_or(0),
            difficulty_id: fflogs_info.and_then(|info| info.difficulty_id).unwrap_or(0) as i32,
            members: Vec::new(),
            self_lease_fflogs_jobs: Vec::new(),
            self_lease_tomestone_jobs: Vec::new(),
            retry_after_ms: PARTY_ENRICHMENT_RETRY_AFTER_MS,
        };
        return Ok(warp::reply::json(&response).into_response());
    }

    let (players_list, parse_docs, final_fflogs_failures, final_tomestone_failures) = tokio::join!(
        async {
            bounded_listing_lookup_result(
                "plugin party players",
                LISTINGS_PLAYER_LOOKUP_TIMEOUT,
                get_players_by_content_ids(state.players_collection(), &unique_member_ids),
            )
            .await
            .unwrap_or_default()
        },
        async {
            if fflogs_info.is_none() {
                HashMap::new()
            } else {
                bounded_listing_lookup_result(
                    "plugin party parse docs",
                    LISTINGS_PARSE_DOC_LOOKUP_TIMEOUT,
                    get_parse_docs(state.parse_collection(), &unique_member_ids),
                )
                .await
                .unwrap_or_default()
            }
        },
        async {
            if fflogs_info.is_none() {
                HashSet::new()
            } else {
                bounded_listing_lookup_result(
                    "plugin party fflogs failures",
                    LISTINGS_PARSE_DOC_LOOKUP_TIMEOUT,
                    get_final_failure_keys(
                        state.fflogs_job_failure_state_collection(),
                        &unique_member_ids,
                        PLUGIN_WORKER_PROCESSOR_KIND,
                    ),
                )
                .await
                .unwrap_or_default()
            }
        },
        async {
            if fflogs_info.is_none_or(|info| info.tomestone.is_none()) {
                HashSet::new()
            } else {
                bounded_listing_lookup_result(
                    "plugin party tomestone failures",
                    LISTINGS_PARSE_DOC_LOOKUP_TIMEOUT,
                    get_final_tomestone_failure_keys(
                        state.tomestone_job_failure_collection(),
                        &unique_member_ids,
                        PLUGIN_WORKER_PROCESSOR_KIND,
                    ),
                )
                .await
                .unwrap_or_default()
            }
        }
    );

    let players_by_id: HashMap<u64, Player> = players_list
        .into_iter()
        .map(|p| (p.content_id, p))
        .collect();
    let now = Utc::now();

    let response = build_party_enrichment_response(
        &state,
        &guard_ctx.client_id,
        &req,
        &unique_member_ids,
        fflogs_info,
        &players_by_id,
        &parse_docs,
        &final_fflogs_failures,
        &final_tomestone_failures,
        now,
    )
    .await;

    Ok(warp::reply::json(&response).into_response())
}

#[cfg(test)]
mod tests;
