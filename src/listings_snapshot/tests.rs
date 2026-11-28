use super::*;
use chrono::Utc;
use mongodb::options::ReturnDocument;
use serde_json::json;

#[test]
fn snapshot_etag_is_stable_and_quoted_for_identical_final_body() {
    let body = br#"{"revision":7,"listings":[]}"#;

    let first = compute_snapshot_etag(body);
    let second = compute_snapshot_etag(body);

    assert_eq!(first, second);
    assert!(first.starts_with("\"sha256-"));
    assert!(first.ends_with('"'));
    assert_eq!(
        format_representation_etag(&first, false).as_deref(),
        Some(first.as_str())
    );
    let gzip_etag = format_representation_etag(&first, true).unwrap();
    assert!(gzip_etag.ends_with("-gzip\""));
    assert_ne!(gzip_etag, first);
}

#[test]
fn payload_hash_is_stable_for_identical_listings_payload() {
    let listings = serde_json::to_vec(&json!([
        { "listing": { "duty_id": 1010 } }
    ]))
    .expect("listings json should serialize");

    let first = compute_payload_hash(&listings);
    let second = compute_payload_hash(&listings);

    assert_eq!(first, second);
    assert!(first.starts_with("sha256-"));
}

#[test]
fn payload_hash_is_independent_of_outer_revision() {
    let listings = json!([{ "listing": { "duty_id": 1010 } }]);
    let revision_one = serde_json::to_vec(&json!({ "revision": 1, "listings": listings }))
        .expect("snapshot json should serialize");
    let revision_two = serde_json::to_vec(&json!({ "revision": 2, "listings": listings }))
        .expect("snapshot json should serialize");
    let listings_json = serde_json::to_vec(&listings).expect("listings json should serialize");

    assert_ne!(
        compute_snapshot_etag(&revision_one),
        compute_snapshot_etag(&revision_two)
    );
    assert_eq!(
        compute_payload_hash(&listings_json),
        compute_payload_hash(&listings_json)
    );
}

#[test]
fn gzip_roundtrip_preserves_body() {
    let body = br#"{"revision":7,"listings":[{"id":1}]}"#;

    let compressed = gzip_body(body).expect("body should gzip");
    let decompressed = gunzip_body(&compressed).expect("body should gunzip");

    assert_eq!(decompressed, body);
}

#[test]
fn materialized_doc_conversion_preserves_metadata_and_decodes_body() {
    let payload = BuiltListingsPayload {
        listings_json: b"[]".to_vec(),
        payload_hash: compute_payload_hash(b"[]"),
    };
    let built = serialize_snapshot(42, "epoch-42", payload).expect("snapshot should serialize");
    let expected = serde_json::to_vec(&super::ApiListingsSnapshot {
        revision: 42,
        revision_epoch: "epoch-42".to_string(),
        listings: Vec::new(),
    })
    .unwrap();
    assert_eq!(built.body, expected);
    let body_str = std::str::from_utf8(&built.body).unwrap();
    let rev_pos = body_str.find("\"revision\"").unwrap();
    let epoch_pos = body_str.find("\"revision_epoch\"").unwrap();
    let listings_pos = body_str.find("\"listings\"").unwrap();
    assert!(rev_pos < epoch_pos && epoch_pos < listings_pos);
    assert_eq!(
        super::gunzip_body(&built.body_gzip).unwrap(),
        expected
    );
    let etag = built.etag.clone();
    let payload_hash = built.payload_hash.clone();

    let doc = materialized_doc_from_snapshot("current", built, 41)
        .expect("materialized snapshot should encode");
    let cached =
        cached_snapshot_from_materialized_doc(&doc).expect("materialized snapshot should decode");

    assert_eq!(doc.id, "current");
    assert_eq!(doc.revision, 42);
    assert_eq!(doc.source_revision, 41);
    assert_eq!(doc.etag, etag);
    assert_eq!(doc.payload_hash, payload_hash);
    assert_eq!(doc.content_type, "application/json; charset=utf-8");
    assert_eq!(doc.content_encoding, "gzip");
    assert!(!doc.body_gzip.bytes.is_empty());

    assert_eq!(cached.revision, 42);
    assert_eq!(cached.etag, Some(etag));
    assert_eq!(cached.content_encoding, Some("gzip".to_string()));
    assert_eq!(cached.body.as_ref(), doc.body_gzip.bytes.as_slice());
    assert_eq!(
        gunzip_body(cached.body.as_ref()).expect("cached body should decode"),
        br#"{"revision":42,"revision_epoch":"epoch-42","listings":[]}"#
    );
}

#[test]
fn source_revision_increment_update_targets_current_document() {
    let (filter, update, options) = listing_source_revision_increment_update("current", Utc::now());

    assert_eq!(filter, mongodb::bson::doc! { "_id": "current" });
    assert_eq!(
        update.get_document("$inc").unwrap(),
        &mongodb::bson::doc! { "revision": 1_i64 }
    );
    assert!(update
        .get_document("$set")
        .unwrap()
        .contains_key("updated_at"));
    assert_eq!(
        update.get_document("$setOnInsert").unwrap(),
        &mongodb::bson::doc! { "_id": "current" }
    );
    assert_eq!(options.upsert, Some(true));
}

#[test]
fn materialized_revision_allocate_update_increments_requested_document() {
    let (filter, update, options) = materialized_revision_allocate_update("current", Utc::now());

    assert_eq!(filter, mongodb::bson::doc! { "_id": "current" });
    assert_eq!(
        update.get_document("$inc").unwrap(),
        &mongodb::bson::doc! { "revision": 1_i64 }
    );
    assert!(update
        .get_document("$set")
        .unwrap()
        .contains_key("updated_at"));
    assert_eq!(
        update.get_document("$setOnInsert").unwrap(),
        &mongodb::bson::doc! { "_id": "current" }
    );
    assert_eq!(options.upsert, Some(true));
    assert!(matches!(
        options.return_document,
        Some(ReturnDocument::After)
    ));
}

#[test]
fn materialized_revision_seed_update_keeps_counter_at_least_current_snapshot() {
    let now = Utc::now();
    let (filter, update, options) = materialized_revision_seed_update("current", now, 42);

    assert_eq!(filter, mongodb::bson::doc! { "_id": "current" });
    assert_eq!(
        update.get_document("$max").unwrap(),
        &mongodb::bson::doc! { "revision": 42_i64 }
    );
    assert_eq!(
        update.get_document("$set").unwrap(),
        &mongodb::bson::doc! {
            "updated_at": mongodb::bson::DateTime::from_chrono(now)
        }
    );
    assert_eq!(
        update.get_document("$setOnInsert").unwrap(),
        &mongodb::bson::doc! { "_id": "current" }
    );
    assert_eq!(options.upsert, Some(true));
}

#[test]
fn materialized_snapshot_cas_filter_rejects_stale_or_same_payload_overwrites() {
    let filter = materialized_snapshot_cas_filter("current", 10, "sha256-new");

    assert_eq!(
        filter,
        mongodb::bson::doc! {
            "_id": "current",
            "$and": [
                {
                    "$or": [
                        { "revision": { "$lt": 10_i64 } },
                        { "revision": { "$exists": false } },
                    ],
                },
                {
                    "$or": [
                        { "payload_hash": { "$ne": "sha256-new" } },
                        { "payload_hash": { "$exists": false } },
                    ],
                },
            ],
        }
    );
}

#[test]
fn public_snapshot_json_omits_members_and_keeps_leader_parse_and_progress() {
    use crate::listing::{
        ConditionFlags, DutyCategory, DutyFinderSettingsFlags, DutyType, LootRuleFlags,
        ObjectiveFlags, PartyFinderListing, SearchAreaFlags,
    };
    use crate::listings_render::{ParseDisplay, ProgressDisplay, RenderableListing};
    use crate::listing_container::QueriedListing;
    use crate::parse_resolver::ParseSource;
    use sestring::SeString;

    let make_listing = |num_parties: u8, slots_available: u8| PartyFinderListing {
        id: 777,
        content_id_lower: 101,
        name: SeString::parse(b"Leader Player").unwrap(),
        description: SeString::parse(b"Clear").unwrap(),
        created_world: 73,
        home_world: 73,
        current_world: 73,
        category: DutyCategory::HighEndDuty,
        duty: 1010,
        duty_type: DutyType::Normal,
        pf_category_high_end: false,
        cfc_excel_high_end: false,
        client_high_end_duty: false,
        beginners_welcome: false,
        seconds_remaining: 1200,
        min_item_level: 0,
        num_parties,
        slots_available,
        last_server_restart: 0,
        objective: ObjectiveFlags::DUTY_COMPLETION,
        conditions: ConditionFlags::empty(),
        duty_finder_settings: DutyFinderSettingsFlags::empty(),
        loot_rules: LootRuleFlags::empty(),
        search_area: SearchAreaFlags::empty(),
        slots: Vec::new(),
        jobs_present: vec![19, 24],
        member_content_ids: vec![101, 202],
        member_jobs: vec![19, 24],
        detail_slot_flags: Vec::new(),
        leader_content_id: 101,
    };

    let now = Utc::now();
    let container = ApiReadableListingContainer::from_renderable(RenderableListing {
        container: QueriedListing {
            created_at: now,
            updated_at: now,
            updated_minute: now,
            time_left: 600.0,
            expires_at_timestamp: Some(1_778_069_000),
            listing: make_listing(1, 8),
        },
        leader_parse: ParseDisplay::new(
            Some(95),
            "parse-pink".to_string(),
            None,
            "parse-none".to_string(),
            false,
            false,
            false,
            false,
            ParseSource::Plugin,
        ),
        leader_progress: ProgressDisplay {
            final_boss_percentage: None,
            final_boss_phase: None,
            final_clear_count: Some(4),
            phase_progress: Vec::new(),
        },
    });

    let serialized = serde_json::to_value(&container).expect("container should serialize");
    let listing_json = &serialized["listing"];
    assert!(
        listing_json.get("members").is_none(),
        "public snapshot JSON must omit members"
    );
    assert_eq!(listing_json["leader_parse"]["primary_percentile"], 95);
    assert_eq!(listing_json["leader_parse"]["primary_color_class"], "parse-pink");
    assert_eq!(listing_json["leader_progress"]["final_clear_count"], 4);
    assert_eq!(listing_json["is_alliance_view"], false);

    let alliance_by_slots =
        ApiReadableListing::from_parts(make_listing(1, 16), ParseDisplay::default(), ProgressDisplay::default());
    assert!(alliance_by_slots.is_alliance_view);

    let alliance_by_parties =
        ApiReadableListing::from_parts(make_listing(3, 8), ParseDisplay::default(), ProgressDisplay::default());
    assert!(alliance_by_parties.is_alliance_view);
}
