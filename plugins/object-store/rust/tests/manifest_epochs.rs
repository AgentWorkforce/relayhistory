//! Backfill, resumption and compatibility with TypeScript manifest v1.
use std::sync::Arc;
use std::time::Duration;

use relayhistory_object_store::layout::RawFormat;
use relayhistory_object_store::manifest::client::{
    apply_chunks, classify, new_manifest, open_epoch, plan_chunks, resume_epoch, ClientAck,
    NewChunk, NewManifest, RemoteState,
};
use relayhistory_object_store::manifest::*;
use relayhistory_object_store::*;

#[path = "manifest_epochs/transitions.rs"]
mod transitions;

const OWNER: &str = "mach-1";
const EXPORTER: &str = "migration:mgr_export";
const RESUMED: &str = include_str!("fixtures/ts-manifest-v1-resumed.json");
const ADOPTED: &str = include_str!("fixtures/ts-manifest-v1-adopted.json");

fn fixture(body: &str) -> (ObjectKey, Manifest) {
    let doc: serde_json::Value = serde_json::from_str(body).unwrap();
    let key = ObjectKey::new(doc["key"].as_str().unwrap()).unwrap();
    let bytes = serde_json::to_vec(&doc["manifest"]).unwrap();
    let m = parse_manifest(&bytes, Some(&key)).unwrap();
    (key, m)
}

fn ndjson_manifest() -> Manifest {
    let (_, m) = fixture(RESUMED);
    new_manifest(NewManifest {
        trace_id: m.trace_id,
        session: m.session,
        writer: m.writer,
        format: RawFormat::Ndjson,
    })
}

fn chunk(n: u64, start: u64, bytes: u64) -> NewChunk {
    NewChunk {
        start_offset: start,
        bytes,
        stored_bytes: bytes / 3 + 1,
        sha256: sha256_hex(format!("chunk-{n}").as_bytes()),
        stored_sha256: sha256_hex(format!("stored-{n}").as_bytes()),
        stored_raw_bytes: Some(bytes),
        raw_sha256: Some(sha256_hex(format!("scrubbed-{n}").as_bytes())),
        records: Some(1),
        first_ts: None,
        last_ts: None,
    }
}

fn fast() -> UpdateOpts {
    UpdateOpts {
        max_attempts: 50,
        backoff_base: Duration::from_millis(2),
        backoff_cap: Duration::from_millis(40),
    }
}

/// What the exporter's write does to `raw`: one sealed epoch after everything
/// already listed, with `raw.owner`, `raw.state` and `raw.updated_at` untouched.
fn with_backfill(raw: &Raw) -> Raw {
    let mut next = raw.clone();
    let epoch = raw.epoch + 1;
    next.epochs.push(EpochRecord {
        epoch,
        opened_at: "2026-10-30T00:00:00.000Z".into(),
        reason: EpochReason::Backfill,
        first_seq: raw.chunk_count,
        opened_by: EXPORTER.into(),
        resumes_epoch: None,
        extra: Default::default(),
    });
    next.epoch = epoch;
    let planned = chunk(900, 0, 500);
    next.chunks.push(ChunkEntry {
        seq: raw.chunk_count,
        epoch,
        start_offset: 0,
        bytes: planned.bytes,
        stored_bytes: planned.stored_bytes,
        sha256_8: planned.sha256[..8].to_string(),
        sha256: planned.sha256,
        stored_sha256: planned.stored_sha256,
        stored_raw_bytes: planned.stored_raw_bytes,
        raw_sha256: planned.raw_sha256,
        compression: Compression::Zstd,
        records: planned.records,
        first_ts: None,
        last_ts: None,
        extra: Default::default(),
    });
    next.chunk_count += 1;
    next.raw_bytes += 500;
    next.stored_bytes += next.chunks.last().unwrap().stored_bytes;
    next.content_sha256 = content_sha256(&next.chunks);
    next.next_offset = 500;
    next
}

fn live_with_backfill() -> Manifest {
    let mut m = ndjson_manifest();
    let planned = plan_chunks(&m.raw, vec![chunk(0, 0, 100), chunk(1, 100, 50)]).unwrap();
    apply_chunks(&mut m.raw, &planned).unwrap();
    m.raw = with_backfill(&m.raw);
    m
}

#[test]
fn a_live_client_resumes_its_offsets_after_a_backfill_epoch() {
    let mut m = live_with_backfill();
    ensure_valid(&m, None).unwrap();
    assert_eq!(m.raw.owner, OWNER, "the exporter never takes the owner");
    assert_eq!(m.raw.next_offset, 500, "end of the exporter's stream");
    assert_eq!(m.raw.live_epoch(), 0);
    assert_eq!(m.raw.live_next_offset(), 150, "the client's own position");

    let err = plan_chunks(&m.raw, vec![chunk(2, 500, 10)]).unwrap_err();
    assert!(err.to_string().contains("resume_epoch"), "{err}");

    let epoch = resume_epoch(&mut m.raw).unwrap();
    assert_eq!(epoch, 2);
    assert_eq!(m.raw.epochs[2].resumes_epoch, Some(0));
    assert_eq!(m.raw.next_offset, 150);
    ensure_valid(&m, None).unwrap();

    let planned = plan_chunks(&m.raw, vec![chunk(2, 150, 10)]).unwrap();
    apply_chunks(&mut m.raw, &planned).unwrap();
    assert_eq!(m.raw.next_offset, 160);
    assert_eq!(m.raw.live_next_offset(), 160);
    ensure_valid(&m, None).unwrap();
}

#[test]
fn classify_never_mistakes_a_backfill_for_the_clients_own_write() {
    let mut m = ndjson_manifest();
    let planned = plan_chunks(&m.raw, vec![chunk(0, 0, 100)]).unwrap();
    apply_chunks(&mut m.raw, &planned).unwrap();
    m.revision = 2;
    let ack = ClientAck::of(&m);

    let mut remote = m.clone();
    remote.raw = with_backfill(&m.raw);
    remote.revision = 3;
    let state = classify(&remote, OWNER, Some(&ack));
    assert_eq!(
        state,
        RemoteState::Backfilled {
            new_chunks: 1,
            new_epochs: 1
        }
    );
    assert!(state.may_write());

    // Once adopted, later server writes are ordinary.
    let adopted = ClientAck::of(&remote);
    assert_eq!(
        classify(&remote, OWNER, Some(&adopted)),
        RemoteState::Unchanged
    );
}

#[test]
fn a_truncation_after_a_backfill_starts_over_and_keeps_the_backfill() {
    let mut m = live_with_backfill();
    open_epoch(&mut m.raw, EpochReason::Truncated).unwrap();
    assert_eq!(m.raw.next_offset, 0);
    let planned = plan_chunks(&m.raw, vec![chunk(2, 0, 10)]).unwrap();
    apply_chunks(&mut m.raw, &planned).unwrap();
    ensure_valid(&m, None).unwrap();
    assert_eq!(m.raw.live_epoch(), 2);
    assert!(m.raw.chunks.iter().any(|c| c.epoch == 1));
}

#[test]
fn open_epoch_rejects_non_source_changes() {
    let mut m = live_with_backfill();
    for reason in [
        EpochReason::Backfill,
        EpochReason::Resumed,
        EpochReason::Adopted,
    ] {
        assert!(open_epoch(&mut m.raw, reason).is_err());
    }
    let mut plain = ndjson_manifest();
    assert!(resume_epoch(&mut plain.raw).is_err());
}

#[test]
fn validator_rejects_malformed_backfill_and_resumed_epochs() {
    type Corrupt = Box<dyn Fn(&mut Manifest)>;
    let cases: Vec<(&str, Corrupt)> = vec![
        (
            "raw.epochs[1].opened_by",
            Box::new(|m| m.raw.epochs[1].opened_by = OWNER.into()),
        ),
        (
            "raw.epochs[1].opened_by",
            Box::new(|m| m.raw.epochs[1].opened_by = "migration:".into()),
        ),
        (
            "raw.epochs[1].opened_by",
            Box::new(|m| m.raw.epochs[1].opened_by = "migration:bad id".into()),
        ),
        ("raw.format", Box::new(|m| m.raw.format = RawFormat::Jsonl)),
        (
            "raw.epochs",
            Box::new(|m| {
                m.raw = with_backfill(&m.raw);
            }),
        ),
        (
            "raw.epochs[1].resumes_epoch",
            Box::new(|m| m.raw.epochs[1].resumes_epoch = Some(0)),
        ),
        (
            "raw.epochs[0].resumes_epoch",
            Box::new(|m| m.raw.epochs[0].resumes_epoch = Some(0)),
        ),
        (
            "raw.epochs[2].resumes_epoch",
            Box::new(|m| {
                resume_epoch(&mut m.raw).unwrap();
                m.raw.epochs[2].resumes_epoch = Some(1);
            }),
        ),
        (
            "raw.epochs[3].reason",
            Box::new(|m| {
                open_epoch(&mut m.raw, EpochReason::Rewritten).unwrap();
                open_epoch(&mut m.raw, EpochReason::Rewritten).unwrap();
                m.raw.epochs[3].reason = EpochReason::Resumed;
                m.raw.epochs[3].resumes_epoch = Some(2);
            }),
        ),
        (
            "raw.chunks[3].start_offset",
            Box::new(|m| {
                resume_epoch(&mut m.raw).unwrap();
                let mut c = plan_chunks(&m.raw, vec![chunk(9, 150, 10)]).unwrap();
                c[0].start_offset = 0;
                m.raw.chunks.extend(c);
                m.raw.chunk_count += 1;
                m.raw.raw_bytes += 10;
                m.raw.stored_bytes += m.raw.chunks[3].stored_bytes;
                m.raw.content_sha256 = content_sha256(&m.raw.chunks);
                m.raw.next_offset = 10;
            }),
        ),
    ];
    for (path, corrupt) in cases {
        let mut m = live_with_backfill();
        corrupt(&mut m);
        let issues = validate(&m, None);
        assert!(issues.iter().any(|i| i.path == path), "{path}: {issues:?}");
    }

    // Empty: a backfill epoch lists at least one chunk.
    let mut empty = ndjson_manifest();
    let planned = plan_chunks(&empty.raw, vec![chunk(0, 0, 10)]).unwrap();
    apply_chunks(&mut empty.raw, &planned).unwrap();
    let live = empty.raw.chunks.clone();
    empty.raw = with_backfill(&empty.raw);
    empty.raw.chunks = live;
    assert!(validate(&empty, None)
        .iter()
        .any(|i| i.path == "raw.epochs[1]"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backfill_commit_and_live_appends_race_without_loss() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(FsStore::new(FsConfig::new(dir.path())).unwrap());
    let (key, _) = fixture(RESUMED);
    let m = ndjson_manifest();
    update_manifest(&*store, &key, &fast(), |_| {
        Ok(Edit::Create(Box::new(m.clone())))
    })
    .await
    .unwrap();

    let live_store = store.clone();
    let live_key = key.clone();
    let live = tokio::spawn(async move {
        for n in 0..6u64 {
            update_manifest(&*live_store, &live_key, &fast(), |m| {
                let m = m.expect("manifest exists");
                let mut raw = m.raw.clone();
                if raw.at_backfill_tail() {
                    resume_epoch(&mut raw)?;
                }
                let at = raw.next_offset;
                let planned = plan_chunks(&raw, vec![chunk(n, at, 10)])?;
                apply_chunks(&mut raw, &planned)?;
                Ok(Edit::client(m.session.clone(), m.writer.clone(), raw))
            })
            .await
            .unwrap();
        }
    });
    let export_store = store.clone();
    let export_key = key.clone();
    let export = tokio::spawn(async move {
        update_manifest(&*export_store, &export_key, &fast(), |m| {
            let m = m.expect("manifest exists");
            Ok(Edit::client(
                m.session.clone(),
                m.writer.clone(),
                with_backfill(&m.raw),
            ))
        })
        .await
        .unwrap();
    });
    live.await.unwrap();
    export.await.unwrap();

    let done = update_manifest(&*store, &key, &fast(), |_| Ok(Edit::Unchanged))
        .await
        .unwrap()
        .manifest
        .unwrap();
    let backfill = done.raw.chunks.iter().filter(|c| c.bytes == 500).count();
    assert_eq!(backfill, 1);
    assert_eq!(done.raw.chunk_count, 7, "no live chunk lost");
    assert_eq!(done.raw.live_next_offset(), 60);
    assert_eq!(done.raw.owner, OWNER);
}

#[test]
fn typescript_manifests_preserve_epochs_and_opaque_writer_fields() {
    for (body, reasons, offset) in [
        (
            ADOPTED,
            vec![EpochReason::Initial, EpochReason::Adopted],
            258,
        ),
        (
            RESUMED,
            vec![
                EpochReason::Initial,
                EpochReason::Backfill,
                EpochReason::Resumed,
            ],
            516,
        ),
    ] {
        let (key, m) = fixture(body);
        assert_eq!(
            m.raw.epochs.iter().map(|e| e.reason).collect::<Vec<_>>(),
            reasons
        );
        assert_eq!(m.raw.live_next_offset(), offset);
        assert_eq!(
            m.writer.extra["capabilities"],
            serde_json::json!(["manifest-epochs-v2"])
        );
        assert_eq!(
            parse_manifest(&serde_json::to_vec(&m).unwrap(), Some(&key)).unwrap(),
            m
        );
    }
}

#[test]
fn validator_rejects_malformed_adopted_epochs() {
    let (_, adopted) = fixture(ADOPTED);
    let check = |path: &str, corrupt: fn(&mut Raw)| {
        let mut m = adopted.clone();
        corrupt(&mut m.raw);
        let issues = validate(&m, None);
        assert!(issues.iter().any(|i| i.path == path), "{path}: {issues:?}");
    };
    check("raw.epochs[1].reason", |r| {
        r.epochs[0].opened_by = OWNER.into()
    });
    check("raw.owner", |r| r.owner = EXPORTER.into());
    check("raw.epochs[1].opened_by", |r| {
        r.epochs[1].opened_by = EXPORTER.into()
    });
    check("raw.epochs[1].resumes_epoch", |r| {
        r.epochs[1].resumes_epoch = Some(0)
    });
    check("raw.epochs", |r| {
        open_epoch(r, EpochReason::Rewritten).unwrap();
        r.epochs[2].reason = EpochReason::Adopted;
    });
}

#[tokio::test]
async fn migration_owner_remains_fenced_and_adoption_is_reader_only() {
    let (key, adopted) = fixture(ADOPTED);
    let mut cold = ndjson_manifest();
    cold.session = adopted.session.clone();
    cold.raw.owner = EXPORTER.into();
    cold.raw.epochs[0] = adopted.raw.epochs[0].clone();
    cold.writer.delivery_instance_id = EXPORTER.into();
    apply_chunks(&mut cold.raw, &adopted.raw.chunks[..1]).unwrap();
    let ack = ClientAck::of(&adopted);
    for previous in [None, Some(&ack)] {
        let state = classify(&cold, OWNER, previous);
        assert!(matches!(state, RemoteState::Fenced { .. }));
        assert!(!state.may_write());
    }
    let dir = tempfile::tempdir().unwrap();
    let store = FsStore::new(FsConfig::new(dir.path())).unwrap();
    let create = update_manifest(&store, &key, &fast(), |_| {
        Ok(Edit::Create(Box::new(adopted.clone())))
    })
    .await;
    assert!(matches!(create, Err(Error::InvalidArgument(_))));
    update_manifest(&store, &key, &fast(), |_| {
        Ok(Edit::Create(Box::new(cold.clone())))
    })
    .await
    .unwrap();
    let result = update_manifest(&store, &key, &fast(), |_| {
        Ok(Edit::client(
            adopted.session.clone(),
            adopted.writer.clone(),
            adopted.raw.clone(),
        ))
    })
    .await;
    assert!(matches!(result, Err(Error::InvalidArgument(_))));
}
