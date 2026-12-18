use super::*;

fn continuation(raw: &Raw) -> ChunkEntry {
    let mut entry = raw.chunks.last().unwrap().clone();
    entry.seq = raw.chunk_count;
    entry.start_offset = raw.next_offset;
    entry
}

#[test]
fn planning_and_applying_cannot_append_to_sealed_history() {
    let mut raw = live_with_backfill().raw;
    let before = raw.clone();
    let next = continuation(&raw);
    assert!(plan_chunks(&raw, vec![chunk(3, raw.next_offset, 10)]).is_err());
    assert!(apply_chunks(&mut raw, std::slice::from_ref(&next)).is_err());
    assert_eq!(raw, before);

    resume_epoch(&mut raw).unwrap();
    let mut batch = plan_chunks(&raw, vec![chunk(3, 150, 10), chunk(4, 160, 10)]).unwrap();
    batch[1].epoch = next.epoch;
    let before = raw.clone();
    assert!(apply_chunks(&mut raw, &batch).is_err());
    assert_eq!(raw, before);
}

#[tokio::test]
async fn update_rejects_valid_looking_edits_to_sealed_history() {
    let dir = tempfile::tempdir().unwrap();
    let store = FsStore::new(FsConfig::new(dir.path())).unwrap();
    let (key, _) = fixture(RESUMED);
    let m = live_with_backfill();
    let opts = fast();
    let initial = update_manifest(&store, &key, &opts, |_| {
        Ok(Edit::Create(Box::new(m.clone())))
    })
    .await
    .unwrap();

    // Bypass both chunk helpers and repair *all* totals so each candidate
    // is valid in isolation, including one that hides growth behind a resume.
    let mut grown = m.raw.clone();
    let entry = continuation(&grown);
    grown.raw_bytes += entry.bytes;
    grown.stored_bytes += entry.stored_bytes;
    grown.next_offset += entry.bytes;
    grown.chunk_count += 1;
    grown.chunks.push(entry);
    grown.content_sha256 = content_sha256(&grown.chunks);
    let mut resumed = grown.clone();
    resume_epoch(&mut resumed).unwrap();
    let mut changed_epoch = m.raw.clone();
    changed_epoch.epochs[1].opened_by = "migration:another".into();
    let mut changed_chunk = m.raw.clone();
    changed_chunk.chunks[2].records = Some(42);
    let mut removed = m.raw.clone();
    removed.chunks.pop();
    removed.epochs.pop();
    removed.epoch = 0;
    apply_chunks(&mut removed, &[]).unwrap();

    for raw in [grown, resumed, changed_epoch, changed_chunk, removed] {
        ensure_valid(
            &Manifest {
                raw: raw.clone(),
                ..m.clone()
            },
            Some(&key),
        )
        .unwrap();
        let result = update_manifest(&store, &key, &opts, |_| {
            Ok(Edit::client(
                m.session.clone(),
                m.writer.clone(),
                raw.clone(),
            ))
        })
        .await;
        assert!(
            matches!(result, Err(Error::InvalidArgument(_))),
            "{result:?}"
        );
    }
    let stored = update_manifest(&store, &key, &opts, |_| Ok(Edit::Unchanged))
        .await
        .unwrap();
    assert_eq!(stored.manifest, initial.manifest);
    assert_eq!(stored.version, initial.version);
}

#[tokio::test]
async fn historical_chunks_stay_immutable_after_the_client_has_resumed() {
    let (key, m) = fixture(RESUMED);
    let dir = tempfile::tempdir().unwrap();
    let store = FsStore::new(FsConfig::new(dir.path())).unwrap();
    update_manifest(&store, &key, &fast(), |_| {
        Ok(Edit::Create(Box::new(m.clone())))
    })
    .await
    .unwrap();

    // Neither the original live chunk nor the backfill is the tail anymore.
    // Changing storage metadata leaves the source hash chain intact.
    for i in [0, 1] {
        let result = update_manifest(&store, &key, &fast(), |current| {
            let current = current.unwrap();
            let mut raw = current.raw.clone();
            raw.chunks[i].stored_sha256 = sha256_hex(b"replacement");
            Ok(Edit::client(
                current.session.clone(),
                current.writer.clone(),
                raw,
            ))
        })
        .await;
        assert!(matches!(result, Err(Error::InvalidArgument(_))));
    }
    let updated = update_manifest(&store, &key, &fast(), |current| {
        let current = current.unwrap();
        let mut raw = current.raw.clone();
        let entries = plan_chunks(&raw, vec![chunk(9, 516, 10)])?;
        apply_chunks(&mut raw, &entries)?;
        Ok(Edit::client(
            current.session.clone(),
            current.writer.clone(),
            raw,
        ))
    })
    .await
    .unwrap()
    .manifest
    .unwrap();
    assert_eq!(updated.raw.live_next_offset(), 526);
    assert!(updated.raw.chunks.starts_with(&m.raw.chunks));
}

#[test]
fn resumption_uses_the_latest_live_source_even_when_empty() {
    for end in [0, 23] {
        let mut m = ndjson_manifest();
        let first = plan_chunks(&m.raw, vec![chunk(0, 0, 100)]).unwrap();
        apply_chunks(&mut m.raw, &first).unwrap();
        open_epoch(&mut m.raw, EpochReason::Rewritten).unwrap();
        if end > 0 {
            let next = plan_chunks(&m.raw, vec![chunk(1, 0, end)]).unwrap();
            apply_chunks(&mut m.raw, &next).unwrap();
        }
        m.raw = with_backfill(&m.raw);
        assert_eq!(m.raw.live_next_offset(), end);
        resume_epoch(&mut m.raw).unwrap();
        assert_eq!(m.raw.epochs[3].resumes_epoch, Some(1));
        assert_eq!(m.raw.next_offset, end);
        ensure_valid(&m, None).unwrap();
        m.raw.epochs[3].resumes_epoch = Some(0);
        assert!(validate(&m, None)
            .iter()
            .any(|i| i.path == "raw.epochs[3].resumes_epoch"));
    }
}
