use std::{
    collections::{HashMap, VecDeque},
    fmt::Write as _,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use base64::{
    decode_config as base64_decode_config, encode as base64_encode,
    encode_config as base64_encode_config, URL_SAFE_NO_PAD,
};
use chrono::{DateTime, TimeDelta, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use warp::{
    http::{HeaderMap, StatusCode},
    Reply,
};

use super::{IngestRateKey, IngestRateLimits, IngestRateWindow, State};

const WINDOW_SECONDS: i64 = 60;
const GUARD_PRUNE_INTERVAL: TimeDelta = TimeDelta::seconds(30);
pub(crate) const MAX_SECURITY_CACHE_ENTRIES: usize = 50_000;
pub(crate) const MAX_INGEST_HEADER_ID_BYTES: usize = 128;

#[derive(Debug, Default)]
pub struct NonceCache {
    entries: HashMap<String, DateTime<Utc>>,
    order: VecDeque<(String, DateTime<Utc>)>,
    last_pruned_at: Option<DateTime<Utc>>,
}

impl NonceCache {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }

    #[cfg(test)]
    pub fn insert(&mut self, key: String, seen_at: DateTime<Utc>) {
        self.entries.insert(key.clone(), seen_at);
        self.order.push_back((key, seen_at));
    }

    pub fn insert_bounded(
        &mut self,
        nonce_key: String,
        now: DateTime<Utc>,
        ttl: TimeDelta,
    ) -> Result<(), GuardError> {
        let prune_interval = GUARD_PRUNE_INTERVAL.min(ttl.max(TimeDelta::zero()));
        if self
            .last_pruned_at
            .is_none_or(|last| now - last >= prune_interval)
        {
            self.prune_expired_front(now, ttl);
            self.last_pruned_at = Some(now);
        }

        if let Some(&seen_at) = self.entries.get(&nonce_key) {
            if seen_at + ttl > now {
                return Err(GuardError::Forbidden("replayed nonce"));
            }
            self.entries.remove(&nonce_key);
        }

        while self.entries.len() >= MAX_SECURITY_CACHE_ENTRIES {
            let Some((oldest_key, oldest_seen_at)) = self.order.pop_front() else {
                if let Some(any_key) = self.entries.keys().next().cloned() {
                    self.entries.remove(&any_key);
                } else {
                    break;
                }
                continue;
            };
            if self.entries.get(&oldest_key) == Some(&oldest_seen_at) {
                self.entries.remove(&oldest_key);
            }
        }

        while self.order.len() > MAX_SECURITY_CACHE_ENTRIES * 2 {
            let Some((stale_key, stale_seen_at)) = self.order.front() else {
                break;
            };
            if self.entries.get(stale_key) != Some(stale_seen_at) || *stale_seen_at + ttl <= now {
                if let Some((removed_key, removed_seen_at)) = self.order.pop_front() {
                    if self.entries.get(&removed_key) == Some(&removed_seen_at)
                        && removed_seen_at + ttl <= now
                    {
                        self.entries.remove(&removed_key);
                    }
                }
            } else {
                break;
            }
        }

        self.entries.insert(nonce_key.clone(), now);
        self.order.push_back((nonce_key, now));
        Ok(())
    }

    fn prune_expired_front(&mut self, now: DateTime<Utc>, ttl: TimeDelta) {
        while let Some((key, seen_at)) = self.order.front() {
            let is_live_match = self.entries.get(key) == Some(seen_at);
            if is_live_match && *seen_at + ttl > now {
                break;
            }
            if let Some((expired_key, expired_seen_at)) = self.order.pop_front() {
                if self.entries.get(&expired_key) == Some(&expired_seen_at)
                    && expired_seen_at + ttl <= now
                {
                    self.entries.remove(&expired_key);
                }
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct RateWindowCache {
    windows: HashMap<IngestRateKey, IngestRateWindow>,
    order: VecDeque<(IngestRateKey, DateTime<Utc>)>,
    last_pruned_at: Option<DateTime<Utc>>,
}

impl RateWindowCache {
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.windows.len()
    }

    #[cfg(test)]
    pub fn contains_key(&self, key: &IngestRateKey) -> bool {
        self.windows.contains_key(key)
    }

    #[cfg(test)]
    pub fn keys(&self) -> impl Iterator<Item = &IngestRateKey> {
        self.windows.keys()
    }

    #[cfg(test)]
    pub fn insert(&mut self, key: IngestRateKey, window: IngestRateWindow) {
        let started = window.window_started;
        self.windows.insert(key.clone(), window);
        self.order.push_back((key, started));
    }

    fn prune_if_due(&mut self, now: DateTime<Utc>) {
        if self
            .last_pruned_at
            .is_some_and(|last| now - last < GUARD_PRUNE_INTERVAL)
        {
            return;
        }
        let stale_after = TimeDelta::seconds(WINDOW_SECONDS * 2);
        while let Some((key, started)) = self.order.front() {
            let is_current = self
                .windows
                .get(key)
                .is_some_and(|window| window.window_started == *started);
            if is_current && (now - *started) <= stale_after {
                break;
            }
            if let Some((stale_key, stale_started)) = self.order.pop_front() {
                if self
                    .windows
                    .get(&stale_key)
                    .is_some_and(|window| window.window_started == stale_started)
                    && (now - stale_started) > stale_after
                {
                    self.windows.remove(&stale_key);
                }
            }
        }
        self.last_pruned_at = Some(now);
    }

    fn check_available(
        &mut self,
        key: &IngestRateKey,
        limit: u32,
        units: u32,
        now: DateTime<Utc>,
    ) -> Result<(), GuardError> {
        if check_window_available(self.windows.get_mut(key), limit, units, now)? {
            self.order.push_back((key.clone(), now));
        }

        Ok(())
    }

    fn record_units(&mut self, key: IngestRateKey, units: u32, now: DateTime<Utc>) {
        if let Some(window) = self.windows.get_mut(&key) {
            if (now - window.window_started).num_seconds() >= WINDOW_SECONDS {
                window.window_started = now;
                window.count = 0;
                self.order.push_back((key, now));
            }
            window.count = window.count.saturating_add(units);
            return;
        }

        while self.windows.len() >= MAX_SECURITY_CACHE_ENTRIES {
            let Some((oldest_key, oldest_started)) = self.order.pop_front() else {
                if let Some(any_key) = self.windows.keys().next().cloned() {
                    self.windows.remove(&any_key);
                } else {
                    break;
                }
                continue;
            };
            if self
                .windows
                .get(&oldest_key)
                .is_some_and(|window| window.window_started == oldest_started)
            {
                self.windows.remove(&oldest_key);
            }
        }

        while self.order.len() > MAX_SECURITY_CACHE_ENTRIES * 2 {
            let Some((key_ref, started_ref)) = self.order.front() else {
                break;
            };
            let is_stale_ref = self
                .windows
                .get(key_ref)
                .is_none_or(|window| window.window_started != *started_ref);
            if is_stale_ref {
                self.order.pop_front();
            } else {
                break;
            }
        }

        self.order.push_back((key.clone(), now));
        self.windows.insert(
            key,
            IngestRateWindow {
                window_started: now,
                count: units,
            },
        );
    }
}

#[derive(Debug, Clone, Copy)]
pub enum IngestEndpoint {
    Contribute,
    ContributeMultiple,
    ContributePlayers,
    ContributeDetail,
    ContributeFflogsJobs,
    ContributeFflogsResults,
    ContributeFflogsLeasesAbandon,
    ContributeTomestoneJobs,
    ContributeTomestoneResults,
    ContributeTomestoneLeasesAbandon,
    PluginListingsEnrichment,
    PluginPartyEnrichment,
}

impl IngestEndpoint {
    pub fn is_fflogs(self) -> bool {
        matches!(
            self,
            Self::ContributeFflogsJobs
                | Self::ContributeFflogsResults
                | Self::ContributeFflogsLeasesAbandon
        )
    }

    pub fn is_tomestone(self) -> bool {
        matches!(
            self,
            Self::ContributeTomestoneJobs
                | Self::ContributeTomestoneResults
                | Self::ContributeTomestoneLeasesAbandon
        )
    }

    fn key(self) -> &'static str {
        match self {
            Self::Contribute => "contribute",
            Self::ContributeMultiple => "contribute_multiple",
            Self::ContributePlayers => "contribute_players",
            Self::ContributeDetail => "contribute_detail",
            Self::ContributeFflogsJobs => "contribute_fflogs_jobs",
            Self::ContributeFflogsResults => "contribute_fflogs_results",
            Self::ContributeFflogsLeasesAbandon => "contribute_fflogs_leases_abandon",
            Self::ContributeTomestoneJobs => "contribute_tomestone_jobs",
            Self::ContributeTomestoneResults => "contribute_tomestone_results",
            Self::ContributeTomestoneLeasesAbandon => "contribute_tomestone_leases_abandon",
            Self::PluginListingsEnrichment => "plugin_listings_enrichment",
            Self::PluginPartyEnrichment => "plugin_party_enrichment",
        }
    }

    fn limit_per_minute(self, limits: &IngestRateLimits) -> u32 {
        match self {
            Self::Contribute => limits.contribute_per_minute,
            Self::ContributeMultiple => limits.multiple_per_minute,
            Self::ContributePlayers => limits.players_per_minute,
            Self::ContributeDetail => limits.detail_per_minute,
            Self::ContributeFflogsJobs => limits.fflogs_jobs_per_minute,
            Self::ContributeFflogsResults => limits.fflogs_results_per_minute,
            Self::ContributeFflogsLeasesAbandon => limits.fflogs_results_per_minute,
            Self::ContributeTomestoneJobs => limits.tomestone_jobs_per_minute,
            Self::ContributeTomestoneResults => limits.tomestone_results_per_minute,
            Self::ContributeTomestoneLeasesAbandon => limits.tomestone_results_per_minute,
            Self::PluginListingsEnrichment => limits.plugin_listings_enrichment_per_minute,
            Self::PluginPartyEnrichment => limits.plugin_party_enrichment_per_minute,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GuardContext {
    pub client_id: String,
    pub request_identity: String,
    pub auth_failure_identity: String,
    pub signature_verified: bool,
    pub open_aggregate_limited: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityScope {
    Detail,
    FflogsJobs,
    FflogsResults,
    FflogsLeasesAbandon,
    TomestoneJobs,
    TomestoneResults,
    TomestoneLeasesAbandon,
    PluginEnrichment,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityClaims {
    pub client_id: String,
    pub scope: CapabilityScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<String>,
    pub issued_at: i64,
    pub expires_at: i64,
}

impl CapabilityClaims {
    pub fn new(
        client_id: String,
        scope: CapabilityScope,
        resource_id: Option<String>,
        issued_at: i64,
        expires_at: i64,
    ) -> Self {
        Self {
            client_id,
            scope,
            resource_id,
            issued_at,
            expires_at,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum GuardError {
    BadRequest(&'static str),
    Unauthorized(&'static str),
    Forbidden(&'static str),
    TooManyRequests { retry_after_seconds: u64 },
}

pub async fn authorize_request(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    method: &str,
    path: &str,
) -> Result<GuardContext, GuardError> {
    authorize_request_with_rate_limit_units(state, endpoint, headers, remote_addr, method, path, 1)
        .await
}

pub async fn authorize_request_with_rate_limit_units(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    method: &str,
    path: &str,
    rate_limit_units: usize,
) -> Result<GuardContext, GuardError> {
    let context =
        authenticate_request(state, endpoint, headers, remote_addr, method, path).await?;
    enforce_guard_rate_limit_units(state, endpoint, &context, rate_limit_units).await?;
    Ok(context)
}

pub async fn authenticate_request(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    method: &str,
    path: &str,
) -> Result<GuardContext, GuardError> {
    authenticate_request_with_body(state, endpoint, headers, remote_addr, method, path, &[]).await
}

pub async fn authenticate_request_with_body(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    method: &str,
    path_and_query: &str,
    body: &[u8],
) -> Result<GuardContext, GuardError> {
    let client_id = validate_client_id_header(headers)?;
    if headers.contains_key("x-rpf-nonce") {
        validate_nonce_header(headers)?;
    }
    let require_signature = state.ingest_security.effective_require_signature(endpoint);
    let trust_loopback = state.ingest_security.trust_loopback_proxy_headers;
    let trusted_relay_secret = state.ingest_security.trusted_relay_shared_secret.as_str();
    let auth_failure_identity = extract_auth_failure_identity_with_relay(
        headers,
        remote_addr,
        trust_loopback,
        trusted_relay_secret,
    );
    let should_attempt_signature = require_signature
        || (state.ingest_security.rate_limit_prefer_client_id && has_signature_headers(headers));

    // Verify HMAC, clock skew, and nonce BEFORE touching auth-failure:ip:* buckets so
    // unauthenticated noise behind a loopback proxy cannot lock out valid signed clients.
    let signature_verified = if should_attempt_signature {
        let auth_result = match verify_signature_with_body(
            state,
            headers,
            remote_addr,
            method,
            path_and_query,
            &client_id,
            body,
        ) {
            Ok(()) => enforce_nonce(state, headers, &client_id).await,
            Err(error) => Err(error),
        };
        if let Err(error) = auth_result {
            enforce_rate_limit_with_limits(
                state,
                endpoint,
                &auth_failure_identity,
                1,
                &state.ingest_security.rate_limits,
            )
            .await?;
            return Err(error);
        }
        true
    } else {
        false
    };

    let prefer_client_id = effective_rate_limit_prefer_client_id(
        state.ingest_security.rate_limit_prefer_client_id,
        signature_verified,
    );
    let request_identity = extract_request_identity_with_relay(
        headers,
        remote_addr,
        prefer_client_id,
        trust_loopback,
        trusted_relay_secret,
        &client_id,
    );

    Ok(GuardContext {
        client_id,
        request_identity,
        auth_failure_identity,
        signature_verified,
        open_aggregate_limited: !signature_verified,
    })
}

pub(crate) struct PreBodyAuthState {
    pub(crate) client_id: String,
    pub(crate) request_identity: String,
    pub(crate) auth_failure_identity: String,
    pub(crate) should_attempt_signature: bool,
    pub(crate) precharged_request_unit: bool,
}

pub(crate) async fn precheck_post_json_request(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    rate_limit_only_authenticate: bool,
) -> Result<PreBodyAuthState, GuardError> {
    let client_id = validate_client_id_header(headers)?;
    if headers.contains_key("x-rpf-nonce") {
        validate_nonce_header(headers)?;
    }
    let require_signature = state.ingest_security.effective_require_signature(endpoint);
    let trust_loopback = state.ingest_security.trust_loopback_proxy_headers;
    let trusted_relay_secret = state.ingest_security.trusted_relay_shared_secret.as_str();
    let auth_failure_identity = extract_auth_failure_identity_with_relay(
        headers,
        remote_addr,
        trust_loopback,
        trusted_relay_secret,
    );
    let should_attempt_signature = require_signature
        || (state.ingest_security.rate_limit_prefer_client_id && has_signature_headers(headers));

    let request_identity = extract_request_identity_with_relay(
        headers,
        remote_addr,
        false,
        trust_loopback,
        trusted_relay_secret,
        &client_id,
    );

    if should_attempt_signature {
        if let Err(error) = precheck_v2_signature_headers(state, headers, remote_addr) {
            enforce_rate_limit_with_limits(
                state,
                endpoint,
                &auth_failure_identity,
                1,
                &state.ingest_security.rate_limits,
            )
            .await?;
            return Err(error);
        }

        if rate_limit_only_authenticate && !state.ingest_security.rate_limit_prefer_client_id {
            enforce_rate_limit_with_limits(
                state,
                endpoint,
                &request_identity,
                1,
                &state.ingest_security.rate_limits,
            )
            .await?;
            return Ok(PreBodyAuthState {
                client_id,
                request_identity,
                auth_failure_identity,
                should_attempt_signature,
                precharged_request_unit: true,
            });
        }

        check_rate_limit_available(
            state,
            endpoint,
            &auth_failure_identity,
            1,
            &state.ingest_security.rate_limits,
        )
        .await?;

        return Ok(PreBodyAuthState {
            client_id,
            request_identity,
            auth_failure_identity,
            should_attempt_signature,
            precharged_request_unit: false,
        });
    }

    let ctx = GuardContext {
        client_id: client_id.clone(),
        request_identity: request_identity.clone(),
        auth_failure_identity: auth_failure_identity.clone(),
        signature_verified: false,
        open_aggregate_limited: true,
    };
    enforce_guard_rate_limit_units(state, endpoint, &ctx, 1).await?;

    Ok(PreBodyAuthState {
        client_id,
        request_identity,
        auth_failure_identity,
        should_attempt_signature: false,
        precharged_request_unit: true,
    })
}

pub(crate) async fn finalize_post_json_auth(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    path_and_query: &str,
    body: &[u8],
    pre: PreBodyAuthState,
    header_capability_scope: Option<CapabilityScope>,
) -> Result<GuardContext, GuardError> {
    let signature_verified = if pre.should_attempt_signature {
        let auth_result = match verify_signature_with_body(
            state,
            headers,
            remote_addr,
            "POST",
            path_and_query,
            &pre.client_id,
            body,
        ) {
            Ok(()) => enforce_nonce(state, headers, &pre.client_id).await,
            Err(error) => Err(error),
        };
        if let Err(error) = auth_result {
            enforce_rate_limit_with_limits(
                state,
                endpoint,
                &pre.auth_failure_identity,
                1,
                &state.ingest_security.rate_limits,
            )
            .await?;
            return Err(error);
        }
        true
    } else {
        false
    };

    let trust_loopback = state.ingest_security.trust_loopback_proxy_headers;
    let trusted_relay_secret = state.ingest_security.trusted_relay_shared_secret.as_str();
    let prefer_client_id = effective_rate_limit_prefer_client_id(
        state.ingest_security.rate_limit_prefer_client_id,
        signature_verified,
    );
    let request_identity = if prefer_client_id {
        extract_request_identity_with_relay(
            headers,
            remote_addr,
            true,
            trust_loopback,
            trusted_relay_secret,
            &pre.client_id,
        )
    } else {
        pre.request_identity
    };

    let ctx = GuardContext {
        client_id: pre.client_id,
        request_identity,
        auth_failure_identity: pre.auth_failure_identity,
        signature_verified,
        open_aggregate_limited: !signature_verified,
    };

    if !pre.precharged_request_unit {
        enforce_guard_rate_limit_units(state, endpoint, &ctx, 1).await?;
    }

    if let Some(scope) = header_capability_scope {
        if let Err(error) = require_capability(state, headers, &ctx.client_id, scope, None) {
            record_capability_auth_failure(state, endpoint, &ctx).await?;
            return Err(error);
        }
    }

    Ok(ctx)
}

pub async fn reserve_rate_limit_units(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    guard_ctx: &GuardContext,
    units: usize,
) -> Result<(), GuardError> {
    enforce_guard_rate_limit_units(state, endpoint, guard_ctx, units).await
}

pub async fn record_capability_auth_failure(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    guard_ctx: &GuardContext,
) -> Result<(), GuardError> {
    enforce_rate_limit_with_limits(
        state,
        endpoint,
        &guard_ctx.auth_failure_identity,
        1,
        &state.ingest_security.rate_limits,
    )
    .await
}

pub fn guard_error_reply(error: GuardError) -> warp::reply::Response {
    match error {
        GuardError::BadRequest(message) => {
            warp::reply::with_status(message, StatusCode::BAD_REQUEST).into_response()
        }
        GuardError::Unauthorized(message) => {
            warp::reply::with_status(message, StatusCode::UNAUTHORIZED).into_response()
        }
        GuardError::Forbidden(message) => {
            warp::reply::with_status(message, StatusCode::FORBIDDEN).into_response()
        }
        GuardError::TooManyRequests {
            retry_after_seconds,
        } => {
            let base = warp::reply::with_status("too many requests", StatusCode::TOO_MANY_REQUESTS);
            warp::reply::with_header(base, "Retry-After", retry_after_seconds.to_string())
                .into_response()
        }
    }
}

fn has_signature_headers(headers: &HeaderMap) -> bool {
    headers.contains_key("x-rpf-signature")
        || headers.contains_key("x-rpf-timestamp")
        || headers.contains_key("x-rpf-nonce")
        || headers.contains_key("x-rpf-signature-version")
}

fn parse_single_ip_header(raw: &str) -> Option<IpAddr> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<IpAddr>().ok()
}

fn parse_forwarded_for_header(raw: &str) -> Option<IpAddr> {
    raw.split(',')
        .map(str::trim)
        .find(|part| !part.is_empty())
        .and_then(|first| first.parse::<IpAddr>().ok())
}

pub(crate) fn has_valid_relay_secret(headers: &HeaderMap, expected_secret: &str) -> bool {
    if expected_secret.is_empty() {
        return false;
    }
    let Some(provided) = header_value(headers, "x-rpf-relay-secret") else {
        return false;
    };
    let expected_digest = Sha256::digest(expected_secret.as_bytes());
    let provided_digest = Sha256::digest(provided.as_bytes());
    constant_time_eq(&provided_digest, &expected_digest)
}

pub fn extract_client_ip_with_relay(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    trust_loopback_proxy_headers: bool,
    trusted_relay_secret: &str,
) -> Option<IpAddr> {
    if has_valid_relay_secret(headers, trusted_relay_secret) {
        if let Some(ip) =
            header_value(headers, "x-rpf-forwarded-for").and_then(parse_forwarded_for_header)
        {
            return Some(ip);
        }
    }
    extract_client_ip(headers, remote_addr, trust_loopback_proxy_headers)
}

pub fn extract_client_ip(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    trust_loopback_proxy_headers: bool,
) -> Option<IpAddr> {
    let peer_ip = remote_addr.map(|addr| addr.ip());
    if trust_loopback_proxy_headers && peer_ip.is_some_and(|ip| ip.is_loopback()) {
        if let Some(ip) = header_value(headers, "cf-connecting-ip").and_then(parse_single_ip_header)
        {
            return Some(ip);
        }
        if let Some(ip) =
            header_value(headers, "x-rpf-forwarded-for").and_then(parse_forwarded_for_header)
        {
            return Some(ip);
        }
        if let Some(ip) =
            header_value(headers, "x-forwarded-for").and_then(parse_forwarded_for_header)
        {
            return Some(ip);
        }
    }
    peer_ip
}

fn is_valid_ingest_header_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_INGEST_HEADER_ID_BYTES
        && value.bytes().all(|b| b.is_ascii() && !b.is_ascii_control())
}

fn validate_client_id_header(headers: &HeaderMap) -> Result<String, GuardError> {
    let Some(raw_header) = headers.get("x-rpf-client-id") else {
        return Ok("anonymous".to_string());
    };
    let raw = raw_header
        .to_str()
        .map_err(|_| GuardError::BadRequest("invalid client id"))?;
    if raw.len() > MAX_INGEST_HEADER_ID_BYTES {
        return Err(GuardError::BadRequest("invalid client id"));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok("anonymous".to_string());
    }
    if !is_valid_ingest_header_token(trimmed) {
        return Err(GuardError::BadRequest("invalid client id"));
    }
    Ok(trimmed.to_string())
}

fn validate_nonce_header<'a>(headers: &'a HeaderMap) -> Result<&'a str, GuardError> {
    let Some(raw_header) = headers.get("x-rpf-nonce") else {
        return Err(GuardError::Unauthorized("missing nonce"));
    };
    let nonce = raw_header
        .to_str()
        .map_err(|_| GuardError::BadRequest("invalid nonce"))?;
    if !is_valid_ingest_header_token(nonce) {
        return Err(GuardError::BadRequest("invalid nonce"));
    }
    Ok(nonce)
}

#[cfg(test)]
fn extract_client_id(headers: &HeaderMap) -> String {
    validate_client_id_header(headers).unwrap_or_else(|_| "anonymous".to_string())
}

#[cfg(test)]
pub fn extract_request_identity(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    prefer_client_id: bool,
) -> String {
    extract_request_identity_with_trust(headers, remote_addr, prefer_client_id, true)
}

#[cfg(test)]
pub fn extract_request_identity_with_trust(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    prefer_client_id: bool,
    trust_loopback_proxy_headers: bool,
) -> String {
    let client_id = extract_client_id(headers);
    extract_request_identity_with_relay(
        headers,
        remote_addr,
        prefer_client_id,
        trust_loopback_proxy_headers,
        "",
        &client_id,
    )
}

fn extract_request_identity_with_relay(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    prefer_client_id: bool,
    trust_loopback_proxy_headers: bool,
    trusted_relay_secret: &str,
    client_id: &str,
) -> String {
    if prefer_client_id && client_id != "anonymous" {
        return format!("client:{client_id}");
    }

    if let Some(client_ip) = extract_client_ip_with_relay(
        headers,
        remote_addr,
        trust_loopback_proxy_headers,
        trusted_relay_secret,
    ) {
        return format!("ip:{client_ip}");
    }

    format!("client:{client_id}")
}

fn extract_auth_failure_identity_with_relay(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    trust_loopback_proxy_headers: bool,
    trusted_relay_secret: &str,
) -> String {
    match extract_client_ip_with_relay(
        headers,
        remote_addr,
        trust_loopback_proxy_headers,
        trusted_relay_secret,
    ) {
        Some(client_ip) => format!("auth-failure:ip:{client_ip}"),
        None => "auth-failure:ip:unknown".to_string(),
    }
}

fn effective_rate_limit_prefer_client_id(
    configured_prefer_client_id: bool,
    require_signature: bool,
) -> bool {
    configured_prefer_client_id && require_signature
}

fn header_value<'a>(headers: &'a HeaderMap, key: &str) -> Option<&'a str> {
    headers.get(key).and_then(|value| value.to_str().ok())
}

fn is_trusted_proxy_request(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    trust_loopback_proxy_headers: bool,
    trusted_relay_secret: &str,
) -> bool {
    if has_valid_relay_secret(headers, trusted_relay_secret) {
        return true;
    }
    let peer_ip = remote_addr.map(|addr| addr.ip());
    trust_loopback_proxy_headers && peer_ip.is_some_and(|ip| ip.is_loopback())
}

fn strip_optional_port(host: &str) -> &str {
    if let Some(rest) = host.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &host[..=end + 1];
        }
        return host;
    }
    match host.rsplit_once(':') {
        Some((bare, port))
            if !bare.contains(':') && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()) =>
        {
            bare
        }
        _ => host,
    }
}

fn is_local_or_container_host_alias(host_without_port: &str) -> bool {
    matches!(
        host_without_port,
        "127.0.0.1" | "localhost" | "[::1]" | "::1" | "server"
    )
}

fn extract_incoming_effective_host(
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    trust_loopback_proxy_headers: bool,
    trusted_relay_secret: &str,
) -> Option<String> {
    let raw = if is_trusted_proxy_request(
        headers,
        remote_addr,
        trust_loopback_proxy_headers,
        trusted_relay_secret,
    ) {
        header_value(headers, "x-forwarded-host")
            .and_then(|value| value.split(',').next())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .or_else(|| {
                header_value(headers, "host")
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
            })
    } else {
        header_value(headers, "host")
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    raw.map(|value| value.to_ascii_lowercase())
}

fn validate_v2_target_host<'a>(
    state: &State,
    headers: &'a HeaderMap,
    remote_addr: Option<SocketAddr>,
) -> Result<&'a str, GuardError> {
    let target_host = header_value(headers, "x-rpf-target-host")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or(GuardError::Unauthorized("missing target host"))?;

    if target_host != target_host.to_ascii_lowercase() {
        return Err(GuardError::BadRequest("invalid target host"));
    }

    if let Some(incoming_effective_host) = extract_incoming_effective_host(
        headers,
        remote_addr,
        state.ingest_security.trust_loopback_proxy_headers,
        state.ingest_security.trusted_relay_shared_secret.as_str(),
    ) {
        let target_bare = strip_optional_port(target_host);
        let incoming_bare = strip_optional_port(&incoming_effective_host);
        if !is_local_or_container_host_alias(target_bare)
            && !is_local_or_container_host_alias(incoming_bare)
            && target_host != incoming_effective_host
        {
            return Err(GuardError::Forbidden("target host mismatch"));
        }
    }

    Ok(target_host)
}

pub(crate) fn sha256_lower_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

struct VerifiedV2HeaderParts<'a> {
    target_host: &'a str,
    timestamp_raw: &'a str,
    nonce: &'a str,
    signature: &'a str,
}

fn precheck_v2_signature_headers<'a>(
    state: &State,
    headers: &'a HeaderMap,
    remote_addr: Option<SocketAddr>,
) -> Result<VerifiedV2HeaderParts<'a>, GuardError> {
    match header_value(headers, "x-rpf-signature-version").map(str::trim) {
        Some("v2") => {}
        _ => return Err(GuardError::Unauthorized("unsupported signature version")),
    }

    let target_host = validate_v2_target_host(state, headers, remote_addr)?;
    let timestamp_raw = header_value(headers, "x-rpf-timestamp")
        .ok_or(GuardError::Unauthorized("missing timestamp"))?;
    let nonce = validate_nonce_header(headers)?;
    let signature = header_value(headers, "x-rpf-signature")
        .ok_or(GuardError::Unauthorized("missing signature"))?;

    let timestamp = timestamp_raw
        .parse::<i64>()
        .map_err(|_| GuardError::BadRequest("invalid timestamp"))?;

    let now = Utc::now().timestamp();
    let Some(skew) = now.checked_sub(timestamp).and_then(|diff| diff.checked_abs()) else {
        return Err(GuardError::Forbidden("timestamp skew exceeded"));
    };
    if skew > state.ingest_security.clock_skew_seconds {
        return Err(GuardError::Forbidden("timestamp skew exceeded"));
    }

    Ok(VerifiedV2HeaderParts {
        target_host,
        timestamp_raw,
        nonce,
        signature,
    })
}

fn verify_signature_with_body(
    state: &Arc<State>,
    headers: &HeaderMap,
    remote_addr: Option<SocketAddr>,
    method: &str,
    path_and_query: &str,
    client_id: &str,
    body: &[u8],
) -> Result<(), GuardError> {
    let parts = precheck_v2_signature_headers(state, headers, remote_addr)?;
    let body_sha256_hex = sha256_lower_hex(body);
    let payload = format!(
        "v2\n{}\n{}\n{}\n{}\n{}\n{}\n{}",
        method,
        parts.target_host,
        path_and_query,
        parts.timestamp_raw,
        parts.nonce,
        client_id,
        body_sha256_hex
    );
    let expected = compute_signature(&state.ingest_security.shared_secret, &payload)
        .map_err(|_| GuardError::Unauthorized("signature setup invalid"))?;

    if !constant_time_eq(parts.signature.as_bytes(), expected.as_bytes()) {
        return Err(GuardError::Unauthorized("invalid signature"));
    }

    Ok(())
}

pub(crate) fn insert_bounded_nonce(
    nonces: &mut NonceCache,
    nonce_key: String,
    now: DateTime<Utc>,
    ttl: TimeDelta,
) -> Result<(), GuardError> {
    nonces.insert_bounded(nonce_key, now, ttl)
}

async fn enforce_nonce(
    state: &Arc<State>,
    headers: &HeaderMap,
    client_id: &str,
) -> Result<(), GuardError> {
    let nonce = validate_nonce_header(headers)?;
    let nonce_key = format!("{}:{}", client_id, nonce);

    let Some(ttl) = TimeDelta::try_seconds(state.ingest_security.nonce_ttl_seconds) else {
        return Err(GuardError::BadRequest("invalid nonce ttl"));
    };

    let now = Utc::now();
    let mut nonces = state.ingest_nonces.write().await;
    insert_bounded_nonce(&mut nonces, nonce_key, now, ttl)
}

async fn check_rate_limit_available(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    request_identity: &str,
    units: usize,
    limits: &IngestRateLimits,
) -> Result<(), GuardError> {
    if units == 0 {
        return Ok(());
    }
    let now = Utc::now();
    let units = u32::try_from(units).unwrap_or(u32::MAX);
    let key = IngestRateKey {
        endpoint: endpoint.key(),
        client_id: request_identity.to_string(),
    };
    let limit = endpoint.limit_per_minute(limits).max(1);
    let mut windows = state.ingest_rate_windows.write().await;
    windows.prune_if_due(now);
    windows.check_available(&key, limit, units, now)
}

async fn enforce_rate_limit_with_limits(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    request_identity: &str,
    units: usize,
    limits: &IngestRateLimits,
) -> Result<(), GuardError> {
    if units == 0 {
        return Ok(());
    }

    let now = Utc::now();
    let units = u32::try_from(units).unwrap_or(u32::MAX);
    let key = IngestRateKey {
        endpoint: endpoint.key(),
        client_id: request_identity.to_string(),
    };
    let limit = endpoint.limit_per_minute(limits).max(1);
    let mut windows = state.ingest_rate_windows.write().await;
    windows.prune_if_due(now);
    windows.check_available(&key, limit, units, now)?;
    windows.record_units(key, units, now);
    Ok(())
}

fn check_window_available(
    window: Option<&mut IngestRateWindow>,
    limit: u32,
    units: u32,
    now: DateTime<Utc>,
) -> Result<bool, GuardError> {
    let Some(window) = window else {
        if units > limit {
            return Err(GuardError::TooManyRequests {
                retry_after_seconds: WINDOW_SECONDS as u64,
            });
        }
        return Ok(false);
    };

    let elapsed = now - window.window_started;
    let reset = elapsed.num_seconds() >= WINDOW_SECONDS;
    if reset {
        window.window_started = now;
        window.count = 0;
    }

    if window.count.saturating_add(units) > limit {
        let retry_after = remaining_window_seconds(window.window_started, now);
        return Err(GuardError::TooManyRequests {
            retry_after_seconds: retry_after,
        });
    }

    Ok(reset)
}

fn record_open_global_units(
    windows: &mut HashMap<&'static str, IngestRateWindow>,
    endpoint_key: &'static str,
    units: u32,
    now: DateTime<Utc>,
) {
    if let Some(window) = windows.get_mut(endpoint_key) {
        if (now - window.window_started).num_seconds() >= WINDOW_SECONDS {
            window.window_started = now;
            window.count = 0;
        }
        window.count = window.count.saturating_add(units);
        return;
    }

    windows.insert(
        endpoint_key,
        IngestRateWindow {
            window_started: now,
            count: units,
        },
    );
}

async fn enforce_guard_rate_limit_units(
    state: &Arc<State>,
    endpoint: IngestEndpoint,
    guard_ctx: &GuardContext,
    units: usize,
) -> Result<(), GuardError> {
    if units == 0 {
        return Ok(());
    }

    let now = Utc::now();
    let units = u32::try_from(units).unwrap_or(u32::MAX);
    let identity_key = IngestRateKey {
        endpoint: endpoint.key(),
        client_id: guard_ctx.request_identity.clone(),
    };
    let identity_limit = endpoint
        .limit_per_minute(&state.ingest_security.rate_limits)
        .max(1);
    let open_limit = endpoint
        .limit_per_minute(&state.ingest_security.open_aggregate_rate_limits)
        .max(1);

    let mut windows = state.ingest_rate_windows.write().await;
    windows.prune_if_due(now);
    windows.check_available(&identity_key, identity_limit, units, now)?;

    if guard_ctx.open_aggregate_limited {
        let mut open_windows = state.ingest_open_rate_windows.write().await;
        check_window_available(open_windows.get_mut(endpoint.key()), open_limit, units, now)?;
        windows.record_units(identity_key, units, now);
        record_open_global_units(&mut open_windows, endpoint.key(), units, now);
    } else {
        windows.record_units(identity_key, units, now);
    }

    Ok(())
}

fn remaining_window_seconds(window_started: DateTime<Utc>, now: DateTime<Utc>) -> u64 {
    let elapsed = (now - window_started).num_seconds().max(0);
    let remaining = (WINDOW_SECONDS - elapsed).max(1);
    remaining as u64
}

fn compute_signature(secret: &str, payload: &str) -> Result<String, hmac::digest::InvalidLength> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())?;
    mac.update(payload.as_bytes());
    let signature = mac.finalize().into_bytes();
    Ok(base64_encode(signature))
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }

    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }

    diff == 0
}

pub fn issue_capability_token(
    secret: &str,
    claims: &CapabilityClaims,
) -> Result<String, GuardError> {
    let payload_json = serde_json::to_vec(claims)
        .map_err(|_| GuardError::Unauthorized("invalid capability claims"))?;
    let payload = base64_encode_config(payload_json, URL_SAFE_NO_PAD);
    let signature = compute_capability_signature(secret, &payload)
        .map_err(|_| GuardError::Unauthorized("capability setup invalid"))?;
    Ok(format!("rpf1.{}.{}", payload, signature))
}

pub fn validate_capability_token(
    secret: &str,
    token: &str,
    expected_scope: CapabilityScope,
    expected_client_id: &str,
    expected_resource_id: Option<&str>,
    now: i64,
) -> Result<CapabilityClaims, GuardError> {
    let mut parts = token.split('.');
    let Some(version) = parts.next() else {
        return Err(GuardError::Unauthorized("invalid capability token"));
    };
    let Some(payload) = parts.next() else {
        return Err(GuardError::Unauthorized("invalid capability token"));
    };
    let Some(signature) = parts.next() else {
        return Err(GuardError::Unauthorized("invalid capability token"));
    };
    if parts.next().is_some() || version != "rpf1" {
        return Err(GuardError::Unauthorized("invalid capability token"));
    }

    let expected_signature = compute_capability_signature(secret, payload)
        .map_err(|_| GuardError::Unauthorized("capability setup invalid"))?;
    if !constant_time_eq(signature.as_bytes(), expected_signature.as_bytes()) {
        return Err(GuardError::Unauthorized("invalid capability token"));
    }

    let payload_json = base64_decode_config(payload, URL_SAFE_NO_PAD)
        .map_err(|_| GuardError::Unauthorized("invalid capability token"))?;
    let claims: CapabilityClaims = serde_json::from_slice(&payload_json)
        .map_err(|_| GuardError::Unauthorized("invalid capability token"))?;

    if claims.scope != expected_scope {
        return Err(GuardError::Forbidden("capability scope mismatch"));
    }
    if claims.client_id != expected_client_id {
        return Err(GuardError::Forbidden("capability client mismatch"));
    }
    if claims.expires_at < now {
        return Err(GuardError::Forbidden("capability expired"));
    }

    match (expected_resource_id, claims.resource_id.as_deref()) {
        (Some(expected), Some(actual)) if expected == actual => {}
        (Some(_), Some(_)) => return Err(GuardError::Forbidden("capability resource mismatch")),
        (Some(_), None) => return Err(GuardError::Forbidden("capability resource mismatch")),
        (None, Some(_)) => return Err(GuardError::Forbidden("capability resource mismatch")),
        (None, None) => {}
    }

    Ok(claims)
}

pub fn require_capability(
    state: &Arc<State>,
    headers: &HeaderMap,
    client_id: &str,
    scope: CapabilityScope,
    resource_id: Option<&str>,
) -> Result<CapabilityClaims, GuardError> {
    if !state
        .ingest_security
        .require_capabilities_for_protected_endpoints
    {
        return Ok(CapabilityClaims::new(
            client_id.to_string(),
            scope,
            resource_id.map(ToOwned::to_owned),
            Utc::now().timestamp(),
            Utc::now().timestamp() + state.ingest_security.capability_session_ttl_seconds,
        ));
    }

    let token = header_value(headers, "x-rpf-capability")
        .ok_or(GuardError::Unauthorized("missing capability token"))?;
    validate_capability_token(
        &state.ingest_security.capability_secret,
        token,
        scope,
        client_id,
        resource_id,
        Utc::now().timestamp(),
    )
}

fn compute_capability_signature(
    secret: &str,
    payload: &str,
) -> Result<String, hmac::digest::InvalidLength> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())?;
    mac.update(payload.as_bytes());
    let signature = mac.finalize().into_bytes();
    Ok(base64_encode_config(signature, URL_SAFE_NO_PAD))
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use chrono::Utc;
    use warp::http::{HeaderMap, HeaderValue};

    use super::{
        authorize_request, compute_signature, effective_rate_limit_prefer_client_id,
        extract_request_identity, issue_capability_token, validate_capability_token,
        CapabilityClaims, CapabilityScope, GuardError, IngestEndpoint,
    };

    fn signed_ingest_headers_with_body(
        secret: &str,
        client_id: &str,
        nonce: &str,
        method: &str,
        path_and_query: &str,
        target_host: &str,
        body: &[u8],
    ) -> HeaderMap {
        let timestamp = Utc::now().timestamp().to_string();
        let body_sha256 = super::sha256_lower_hex(body);
        let payload = format!(
            "v2\n{method}\n{target_host}\n{path_and_query}\n{timestamp}\n{nonce}\n{client_id}\n{body_sha256}"
        );
        let signature = compute_signature(secret, &payload).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-rpf-signature-version", HeaderValue::from_static("v2"));
        headers.insert(
            "x-rpf-target-host",
            HeaderValue::from_str(target_host).unwrap(),
        );
        headers.insert("x-rpf-client-id", HeaderValue::from_str(client_id).unwrap());
        headers.insert(
            "x-rpf-timestamp",
            HeaderValue::from_str(&timestamp).unwrap(),
        );
        headers.insert("x-rpf-nonce", HeaderValue::from_str(nonce).unwrap());
        headers.insert(
            "x-rpf-signature",
            HeaderValue::from_str(&signature).unwrap(),
        );
        headers
    }

    fn signed_ingest_headers(
        secret: &str,
        client_id: &str,
        nonce: &str,
        method: &str,
        path: &str,
    ) -> HeaderMap {
        signed_ingest_headers_with_body(secret, client_id, nonce, method, path, "test.local", b"")
    }

    #[test]
    fn capability_token_round_trips_for_expected_scope_and_resource() {
        let claims = CapabilityClaims::new(
            "client-123".to_string(),
            CapabilityScope::Detail,
            Some("listing:42".to_string()),
            1_700_000_000,
            1_700_000_300,
        );
        let token = issue_capability_token("server-secret", &claims).unwrap();

        let validated = validate_capability_token(
            "server-secret",
            &token,
            CapabilityScope::Detail,
            "client-123",
            Some("listing:42"),
            1_700_000_100,
        )
        .unwrap();

        assert_eq!(validated.client_id, "client-123");
        assert_eq!(validated.resource_id.as_deref(), Some("listing:42"));
    }

    #[test]
    fn capability_token_rejects_wrong_resource_binding() {
        let claims = CapabilityClaims::new(
            "client-123".to_string(),
            CapabilityScope::Detail,
            Some("listing:42".to_string()),
            1_700_000_000,
            1_700_000_300,
        );
        let token = issue_capability_token("server-secret", &claims).unwrap();

        let error = validate_capability_token(
            "server-secret",
            &token,
            CapabilityScope::Detail,
            "client-123",
            Some("listing:99"),
            1_700_000_100,
        )
        .unwrap_err();

        assert!(matches!(
            error,
            GuardError::Forbidden("capability resource mismatch")
        ));
    }

    #[test]
    fn request_identity_defaults_to_remote_ip_over_client_id_header() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-rpf-client-id",
            HeaderValue::from_static("user-provided-id"),
        );

        let identity = extract_request_identity(
            &headers,
            Some(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)),
                4321,
            )),
            false,
        );

        assert_eq!(identity, "ip:10.0.0.9");
    }

    #[test]
    fn request_identity_can_prefer_client_id_for_relayed_ingest() {
        let mut headers = HeaderMap::new();
        headers.insert("x-rpf-client-id", HeaderValue::from_static("client-a"));

        let identity = extract_request_identity(
            &headers,
            Some(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)),
                4321,
            )),
            true,
        );

        assert_eq!(identity, "client:client-a");
    }

    #[test]
    fn client_id_preference_is_disabled_when_signature_verification_is_disabled() {
        assert!(!effective_rate_limit_prefer_client_id(true, false));
        assert!(effective_rate_limit_prefer_client_id(true, true));
        assert!(!effective_rate_limit_prefer_client_id(false, true));
    }

    #[tokio::test]
    async fn relay_client_id_rate_limit_is_applied_after_signature_verification() {
        let state =
            crate::web::test_support::state_with_signature_required_relay_rate_limit(1).await;
        let method = "POST";
        let path = "/contribute/detail";
        let remote_addr = Some(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)),
            4321,
        ));

        let client_a_headers =
            signed_ingest_headers("test-shared-secret", "client-a", "nonce-a", method, path);
        let client_a_context = authorize_request(
            &state,
            IngestEndpoint::ContributeDetail,
            &client_a_headers,
            remote_addr,
            method,
            path,
        )
        .await
        .unwrap();
        assert_eq!(client_a_context.request_identity, "client:client-a");

        let client_b_headers =
            signed_ingest_headers("test-shared-secret", "client-b", "nonce-b", method, path);
        let client_b_context = authorize_request(
            &state,
            IngestEndpoint::ContributeDetail,
            &client_b_headers,
            remote_addr,
            method,
            path,
        )
        .await
        .unwrap();
        assert_eq!(client_b_context.request_identity, "client:client-b");

        let windows = state.ingest_rate_windows.read().await;
        assert!(windows.keys().any(|key| key.client_id == "client:client-a"));
        assert!(windows.keys().any(|key| key.client_id == "client:client-b"));
        assert!(!windows.keys().any(|key| key.client_id == "ip:10.0.0.9"));
    }

    #[tokio::test]
    async fn relay_auth_failures_are_limited_by_remote_ip_before_client_id_spray() {
        let state =
            crate::web::test_support::state_with_signature_required_relay_rate_limit(1).await;
        let method = "POST";
        let path = "/contribute/detail";
        let remote_addr = Some(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9)),
            4321,
        ));

        let bad_headers =
            signed_ingest_headers("wrong-secret", "spray-client", "bad-nonce", method, path);
        let error = authorize_request(
            &state,
            IngestEndpoint::ContributeDetail,
            &bad_headers,
            remote_addr,
            method,
            path,
        )
        .await
        .unwrap_err();

        assert!(matches!(
            error,
            GuardError::Unauthorized("invalid signature")
        ));
        assert!(state
            .ingest_rate_windows
            .read()
            .await
            .keys()
            .any(|key| key.client_id == "auth-failure:ip:10.0.0.9"));

        let second_bad_headers = signed_ingest_headers(
            "wrong-secret",
            "spray-client-2",
            "bad-nonce-2",
            method,
            path,
        );
        let error = authorize_request(
            &state,
            IngestEndpoint::ContributeDetail,
            &second_bad_headers,
            remote_addr,
            method,
            path,
        )
        .await
        .unwrap_err();

        assert!(matches!(error, GuardError::TooManyRequests { .. }));
    }

    #[tokio::test]
    async fn open_mode_allows_unsigned_contribute_while_fflogs_toggle_enforces_signatures() {
        let mut state = crate::web::test_support::state_with_signature_required().await;
        {
            let mutable = std::sync::Arc::get_mut(&mut state).unwrap();
            mutable.ingest_security.require_signature = false;
            mutable.ingest_security.require_signature_for_fflogs = Some(true);
            mutable.ingest_security.rate_limit_prefer_client_id = true;
        }
        let peer = Some(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)),
            4000,
        ));
        let headers = HeaderMap::new();

        let contrib_ctx = authorize_request(
            &state,
            IngestEndpoint::Contribute,
            &headers,
            peer,
            "POST",
            "/contribute",
        )
        .await
        .expect("open mode should permit unsigned /contribute");
        assert_eq!(contrib_ctx.request_identity, "ip:198.51.100.10");

        let fflogs_err = authorize_request(
            &state,
            IngestEndpoint::ContributeFflogsJobs,
            &headers,
            peer,
            "GET",
            "/contribute/fflogs/jobs",
        )
        .await
        .expect_err("fflogs toggle must enforce signatures even when contribute is open");
        assert!(matches!(fflogs_err, GuardError::Unauthorized(_)));

        let signed_fflogs = signed_ingest_headers(
            "test-shared-secret",
            "worker-1",
            "nonce-fflogs-1",
            "GET",
            "/contribute/fflogs/jobs",
        );
        let fflogs_ctx = authorize_request(
            &state,
            IngestEndpoint::ContributeFflogsJobs,
            &signed_fflogs,
            peer,
            "GET",
            "/contribute/fflogs/jobs",
        )
        .await
        .expect("signed fflogs request should pass");
        assert_eq!(fflogs_ctx.request_identity, "client:worker-1");

        mutable_signature_test_for_tomestone(&peer).await;
    }

    async fn mutable_signature_test_for_tomestone(peer: &Option<SocketAddr>) {
        let mut state = crate::web::test_support::state_with_signature_required().await;
        {
            let mutable = std::sync::Arc::get_mut(&mut state).unwrap();
            mutable.ingest_security.require_signature = false;
            mutable.ingest_security.require_signature_for_tomestone = Some(true);
        }
        let err = authorize_request(
            &state,
            IngestEndpoint::ContributeTomestoneJobs,
            &HeaderMap::new(),
            *peer,
            "GET",
            "/contribute/tomestone/jobs",
        )
        .await
        .expect_err("tomestone toggle must enforce signatures even when contribute is open");
        assert!(matches!(err, GuardError::Unauthorized(_)));
    }

    #[tokio::test]
    async fn loopback_proxy_headers_trust_cf_connecting_ip_when_enabled() {
        let state = crate::web::test_support::state_with_signature_required().await;
        let loopback_peer = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8443));
        let mut headers = HeaderMap::new();
        headers.insert("cf-connecting-ip", "203.0.113.42".parse().unwrap());
        headers.insert("x-forwarded-for", "198.51.100.99, 10.0.0.1".parse().unwrap());

        assert_eq!(
            super::extract_client_ip(&headers, loopback_peer, true),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42)))
        );
        assert_eq!(
            super::extract_client_ip(&headers, loopback_peer, false),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST))
        );

        let non_loopback_peer = Some(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)),
            8443,
        ));
        assert_eq!(
            super::extract_client_ip(&headers, non_loopback_peer, true),
            Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)))
        );

        let mut mutable_state = state;
        {
            let mutable = std::sync::Arc::get_mut(&mut mutable_state).unwrap();
            mutable.ingest_security.require_signature = false;
            mutable.ingest_security.open_aggregate_rate_limits.contribute_per_minute = 2;
            mutable.ingest_security.rate_limits.contribute_per_minute = 10;
        }

        for expected_status in [true, true, false] {
            let mut open_headers = HeaderMap::new();
            open_headers.insert("cf-connecting-ip", "203.0.113.50".parse().unwrap());
            let result = authorize_request(
                &mutable_state,
                IngestEndpoint::Contribute,
                &open_headers,
                non_loopback_peer,
                "POST",
                "/contribute",
            )
            .await;
            assert_eq!(result.is_ok(), expected_status);
        }
    }

    #[tokio::test]
    async fn valid_signed_client_behind_loopback_is_not_locked_out_by_unauthenticated_ip_noise() {
        let mut state =
            crate::web::test_support::state_with_signature_required_relay_rate_limit(1).await;
        {
            let mutable = std::sync::Arc::get_mut(&mut state).unwrap();
            mutable.ingest_security.rate_limit_prefer_client_id = true;
            mutable.ingest_security.trust_loopback_proxy_headers = false;
        }
        let loopback_peer = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000));
        let method = "POST";
        let path = "/contribute/detail";

        let bad_1 = signed_ingest_headers("wrong-secret", "noise-1", "bad-1", method, path);
        let err_1 = authorize_request(
            &state,
            IngestEndpoint::ContributeDetail,
            &bad_1,
            loopback_peer,
            method,
            path,
        )
        .await
        .unwrap_err();
        assert!(matches!(err_1, GuardError::Unauthorized(_)));

        let bad_2 = signed_ingest_headers("wrong-secret", "noise-2", "bad-2", method, path);
        let err_2 = authorize_request(
            &state,
            IngestEndpoint::ContributeDetail,
            &bad_2,
            loopback_peer,
            method,
            path,
        )
        .await
        .unwrap_err();
        assert!(matches!(err_2, GuardError::TooManyRequests { .. }));

        let valid_headers =
            signed_ingest_headers("test-shared-secret", "valid-relay", "good-1", method, path);
        let valid_ctx = authorize_request(
            &state,
            IngestEndpoint::ContributeDetail,
            &valid_headers,
            loopback_peer,
            method,
            path,
        )
        .await
        .expect("valid signed client behind loopback must not be blocked by auth-failure:ip:127.0.0.1");
        assert_eq!(valid_ctx.request_identity, "client:valid-relay");
    }

    #[test]
    fn nonce_and_rate_window_caches_stay_bounded_at_max_entries() {
        let now = Utc::now();
        let ttl = chrono::TimeDelta::seconds(300);
        let mut nonces = super::NonceCache::default();
        for idx in 0..super::MAX_SECURITY_CACHE_ENTRIES {
            nonces.insert(format!("n-{idx}"), now);
        }
        super::insert_bounded_nonce(&mut nonces, "fresh-nonce".to_string(), now, ttl)
            .expect("inserting new nonce past cap should evict oldest");
        assert_eq!(nonces.len(), super::MAX_SECURITY_CACHE_ENTRIES);
        assert!(nonces.contains_key("fresh-nonce"));
        assert!(!nonces.contains_key("n-0"));

        let mut windows = super::RateWindowCache::default();
        for idx in 0..super::MAX_SECURITY_CACHE_ENTRIES {
            windows.insert(
                crate::web::IngestRateKey {
                    endpoint: "contribute",
                    client_id: format!("c-{idx}"),
                },
                crate::web::IngestRateWindow {
                    window_started: now,
                    count: 1,
                },
            );
        }
        windows.record_units(
            crate::web::IngestRateKey {
                endpoint: "contribute",
                client_id: "fresh-client".to_string(),
            },
            1,
            now,
        );
        assert_eq!(windows.len(), super::MAX_SECURITY_CACHE_ENTRIES);
        assert!(windows.contains_key(&crate::web::IngestRateKey {
            endpoint: "contribute",
            client_id: "fresh-client".to_string(),
        }));
        assert!(!windows.contains_key(&crate::web::IngestRateKey {
            endpoint: "contribute",
            client_id: "c-0".to_string(),
        }));
    }

    #[tokio::test]
    async fn authenticated_relay_secret_prioritizes_x_rpf_forwarded_for_and_isolates_rate_limits() {
        let mut state = crate::web::test_support::state_with_signature_required().await;
        {
            let mutable = std::sync::Arc::get_mut(&mut state).unwrap();
            mutable.ingest_security.require_signature = false;
            mutable.ingest_security.require_capabilities_for_protected_endpoints = false;
            mutable.ingest_security.trusted_relay_shared_secret = "relay-secret-123".to_string();
            mutable.ingest_security.rate_limits.contribute_per_minute = 1;
            mutable.ingest_security.open_aggregate_rate_limits.contribute_per_minute = 100;
        }

        let loopback_peer = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000));
        let docker_bridge_peer = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(172, 18, 0, 5)), 9000));

        // 1. Valid relay secret overrides cf-connecting-ip (Koyeb egress) on loopback peer.
        let mut relay_a = HeaderMap::new();
        relay_a.insert("x-rpf-relay-secret", HeaderValue::from_static("relay-secret-123"));
        relay_a.insert("x-rpf-forwarded-for", HeaderValue::from_static("198.51.100.10"));
        relay_a.insert("cf-connecting-ip", HeaderValue::from_static("203.0.113.1"));
        let ctx_a = authorize_request(
            &state,
            IngestEndpoint::Contribute,
            &relay_a,
            loopback_peer,
            "POST",
            "/contribute",
        )
        .await
        .expect("first player through authenticated relay must succeed");
        assert_eq!(ctx_a.request_identity, "ip:198.51.100.10");

        // Second request from same player IP hits per-IP limit (1/min).
        let err_a = authorize_request(
            &state,
            IngestEndpoint::Contribute,
            &relay_a,
            loopback_peer,
            "POST",
            "/contribute",
        )
        .await
        .unwrap_err();
        assert!(matches!(err_a, GuardError::TooManyRequests { .. }));

        // Different player through same Koyeb egress + non-loopback Docker peer gets independent limit.
        let mut relay_b = HeaderMap::new();
        relay_b.insert("x-rpf-relay-secret", HeaderValue::from_static("relay-secret-123"));
        relay_b.insert("x-rpf-forwarded-for", HeaderValue::from_static("198.51.100.11"));
        relay_b.insert("cf-connecting-ip", HeaderValue::from_static("203.0.113.1"));
        let ctx_b = authorize_request(
            &state,
            IngestEndpoint::Contribute,
            &relay_b,
            docker_bridge_peer,
            "POST",
            "/contribute",
        )
        .await
        .expect("second player IP through authenticated relay must remain isolated");
        assert_eq!(ctx_b.request_identity, "ip:198.51.100.11");

        // 2. Missing or wrong relay secret ignores spoofed x-rpf-forwarded-for.
        let mut wrong_secret = HeaderMap::new();
        wrong_secret.insert("x-rpf-relay-secret", HeaderValue::from_static("wrong-secret"));
        wrong_secret.insert("x-rpf-forwarded-for", HeaderValue::from_static("198.51.100.99"));
        wrong_secret.insert("cf-connecting-ip", HeaderValue::from_static("203.0.113.2"));
        assert_eq!(
            super::extract_client_ip_with_relay(
                &wrong_secret,
                loopback_peer,
                true,
                "relay-secret-123",
            ),
            Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 2)))
        );
        assert_eq!(
            super::extract_client_ip_with_relay(
                &wrong_secret,
                docker_bridge_peer,
                true,
                "relay-secret-123",
            ),
            Some(IpAddr::V4(Ipv4Addr::new(172, 18, 0, 5)))
        );
    }

    #[tokio::test]
    async fn strict_hmac_v2_rejects_v1_missing_target_host_mismatch_and_body_tamper() {
        let state = crate::web::test_support::state_with_signature_required().await;
        let non_loopback = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)), 4321));
        let loopback = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4321));

        // 1. Missing version or v1 version fails with 401 unsupported signature version.
        let mut v1_headers = signed_ingest_headers_with_body(
            "test-shared-secret",
            "worker-v2",
            "nonce-v1-reject",
            "POST",
            "/contribute",
            "rpfr.bfcode.shop",
            b"{}",
        );
        v1_headers.insert("x-rpf-signature-version", HeaderValue::from_static("v1"));
        let err_v1 = super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &v1_headers,
            non_loopback,
            "POST",
            "/contribute",
            b"{}",
        )
        .await
        .unwrap_err();
        assert!(matches!(err_v1, GuardError::Unauthorized("unsupported signature version")));

        v1_headers.remove("x-rpf-signature-version");
        let err_missing = super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &v1_headers,
            non_loopback,
            "POST",
            "/contribute",
            b"{}",
        )
        .await
        .unwrap_err();
        assert!(matches!(err_missing, GuardError::Unauthorized("unsupported signature version")));

        // 2. Host mismatch rejected with 403 target host mismatch when neither is a local alias.
        let mut mismatch_headers = signed_ingest_headers_with_body(
            "test-shared-secret",
            "worker-v2",
            "nonce-host-mismatch",
            "POST",
            "/contribute",
            "rpfr.bfcode.shop",
            b"{}",
        );
        mismatch_headers.insert("host", HeaderValue::from_static("other.bfcode.shop"));
        let err_host = super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &mismatch_headers,
            non_loopback,
            "POST",
            "/contribute",
            b"{}",
        )
        .await
        .unwrap_err();
        assert!(matches!(err_host, GuardError::Forbidden("target host mismatch")));

        // 3. Container/local alias (`server:8080`, `127.0.0.1:8080`) matches public target host, and x-forwarded-host on loopback wins.
        mismatch_headers.insert("host", HeaderValue::from_static("server:8080"));
        assert!(super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &mismatch_headers,
            loopback,
            "POST",
            "/contribute",
            b"{}",
        )
        .await
        .is_ok());

        // 4. Body tamper fails HMAC verification.
        let valid_post = signed_ingest_headers_with_body(
            "test-shared-secret",
            "worker-v2",
            "nonce-body-tamper",
            "POST",
            "/contribute",
            "rpfr.bfcode.shop",
            br#"{"ok":true}"#,
        );
        let err_tamper = super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &valid_post,
            non_loopback,
            "POST",
            "/contribute",
            br#"{"ok":false}"#,
        )
        .await
        .unwrap_err();
        assert!(matches!(err_tamper, GuardError::Unauthorized("invalid signature")));
    }

    #[test]
    fn nonce_cache_periodic_prune_evicts_expired_on_interval_and_allows_reuse_after_ttl() {
        let t0 = Utc::now();
        let ttl = chrono::TimeDelta::seconds(10);
        let mut nonces = super::NonceCache::default();
        super::insert_bounded_nonce(&mut nonces, "n1".to_string(), t0, ttl).unwrap();
        assert!(matches!(
            super::insert_bounded_nonce(&mut nonces, "n1".to_string(), t0 + chrono::TimeDelta::seconds(5), ttl),
            Err(GuardError::Forbidden("replayed nonce"))
        ));

        // After TTL passes, re-inserting same key succeeds and prunes expired front entries.
        let t2 = t0 + chrono::TimeDelta::seconds(31);
        super::insert_bounded_nonce(&mut nonces, "n2".to_string(), t2, ttl).unwrap();
        assert!(!nonces.contains_key("n1"));
        assert_eq!(nonces.len(), 1);
    }

    #[tokio::test]
    async fn ip_flood_eviction_does_not_evict_open_global_rate_limit_counts() {
        let mut state = crate::web::test_support::state_with_signature_required().await;
        {
            let mutable = std::sync::Arc::get_mut(&mut state).unwrap();
            mutable.ingest_security.require_signature = false;
            mutable.ingest_security.rate_limits.contribute_per_minute = 100;
            mutable
                .ingest_security
                .open_aggregate_rate_limits
                .contribute_per_minute = 2;
        }

        let headers = HeaderMap::new();
        let peer_1 = Some(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1)),
            4000,
        ));
        authorize_request(
            &state,
            IngestEndpoint::Contribute,
            &headers,
            peer_1,
            "POST",
            "/contribute",
        )
        .await
        .expect("first open request should succeed");

        let now = Utc::now();
        {
            let mut windows = state.ingest_rate_windows.write().await;
            for idx in 0..super::MAX_SECURITY_CACHE_ENTRIES {
                windows.insert(
                    crate::web::IngestRateKey {
                        endpoint: "contribute",
                        client_id: format!("ip:flood-{idx}"),
                    },
                    crate::web::IngestRateWindow {
                        window_started: now,
                        count: 1,
                    },
                );
            }
        }

        // Next request triggers FIFO eviction of older IP buckets in RateWindowCache.
        let peer_2 = Some(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 2)),
            4000,
        ));
        authorize_request(
            &state,
            IngestEndpoint::Contribute,
            &headers,
            peer_2,
            "POST",
            "/contribute",
        )
        .await
        .expect("second open request should consume remaining global quota");

        assert!(
            !state
                .ingest_rate_windows
                .read()
                .await
                .contains_key(&crate::web::IngestRateKey {
                    endpoint: "contribute",
                    client_id: "ip:198.51.100.1".to_string(),
                }),
            "IP flood must have evicted the earlier IP entry from RateWindowCache"
        );
        assert_eq!(
            state
                .ingest_open_rate_windows
                .read()
                .await
                .get("contribute")
                .map(|w| w.count),
            Some(2),
            "open_global count must remain intact despite RateWindowCache eviction"
        );

        let peer_3 = Some(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(198, 51, 100, 3)),
            4000,
        ));
        let err = authorize_request(
            &state,
            IngestEndpoint::Contribute,
            &headers,
            peer_3,
            "POST",
            "/contribute",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, GuardError::TooManyRequests { .. }),
            "open_global cap must still reject 3rd request after IP flood eviction"
        );
    }

    #[tokio::test]
    async fn oversized_or_invalid_client_id_and_nonce_are_rejected_before_cache_insertion() {
        let state = crate::web::test_support::state_with_signature_required().await;
        let peer = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4321));

        let oversized_id = "c".repeat(super::MAX_INGEST_HEADER_ID_BYTES + 1);
        let mut bad_client_headers = HeaderMap::new();
        bad_client_headers.insert("x-rpf-client-id", HeaderValue::from_str(&oversized_id).unwrap());
        let err = super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &bad_client_headers,
            peer,
            "POST",
            "/contribute",
            b"{}",
        )
        .await
        .unwrap_err();
        assert!(matches!(err, GuardError::BadRequest("invalid client id")));
        assert_eq!(
            super::guard_error_reply(err).status(),
            warp::http::StatusCode::BAD_REQUEST
        );

        let oversized_nonce = "n".repeat(super::MAX_INGEST_HEADER_ID_BYTES + 1);
        let mut bad_nonce_headers = signed_ingest_headers_with_body(
            "test-shared-secret",
            "valid-client",
            &oversized_nonce,
            "POST",
            "/contribute",
            "test.local",
            b"{}",
        );
        bad_nonce_headers.insert("host", HeaderValue::from_static("test.local"));
        let err = super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &bad_nonce_headers,
            peer,
            "POST",
            "/contribute",
            b"{}",
        )
        .await
        .unwrap_err();
        assert!(matches!(err, GuardError::BadRequest("invalid nonce")));
        assert_eq!(
            super::guard_error_reply(err).status(),
            warp::http::StatusCode::BAD_REQUEST
        );

        // Non-ASCII / control character headers must also be rejected cleanly.
        let mut non_ascii_headers = HeaderMap::new();
        non_ascii_headers.insert("x-rpf-client-id", HeaderValue::from_bytes(b"client-\x80").unwrap());
        let err = super::authenticate_request_with_body(
            &state,
            IngestEndpoint::Contribute,
            &non_ascii_headers,
            peer,
            "POST",
            "/contribute",
            b"{}",
        )
        .await
        .unwrap_err();
        assert!(matches!(err, GuardError::BadRequest("invalid client id")));

        assert!(state.ingest_nonces.read().await.is_empty());
        assert_eq!(state.ingest_rate_windows.read().await.len(), 0);
    }
}
