//! Shared contract for fenced stores: fence, fenced writes, catalog and
//! change feed. Every adapter runs the same checks.
use super::event;
use event_stream::*;
use std::{sync::Arc, time::Duration};

/// How a test opens handles on one shared store.
pub trait FenceHarness {
    type Store: FencedStore + StreamCatalog + ChangeFeed;
    fn options(&self, epoch: FenceEpoch) -> <Self::Store as EventStore>::Options;
    /// False when only one handle can be open at a time (SQLite's file lock).
    fn concurrent(&self) -> bool;
}

async fn open<H: FenceHarness>(harness: &H, epoch: u64) -> Result<H::Store> {
    H::Store::open(harness.options(FenceEpoch(epoch))).await
}

fn batch(items: Vec<(StreamKey, NewEvent)>) -> AppendBatch {
    AppendBatch::new(
        items
            .into_iter()
            .map(|(stream, event)| AppendRequest { stream, event })
            .collect(),
        AppendBatchLimits {
            max_records: MAX_APPEND_BATCH_RECORDS,
            max_bytes: 1024 * 1024,
        },
    )
    .unwrap()
}

fn id(name: &str) -> StreamId {
    StreamId::new(name).unwrap()
}

async fn read_all<S: EventStore>(store: &S, stream: &StreamKey) -> Vec<Arc<Record>> {
    let tail = store.bounds(stream).await.unwrap().tail.offset;
    let mut records = Vec::new();
    let mut after = 0;
    while after < tail {
        let page = store
            .read_range(
                stream,
                after,
                tail,
                PageLimits {
                    max_records: 64,
                    max_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap();
        after = page.next_after.offset;
        records.extend(page.records);
    }
    records
}

/// Run every fence check against one adapter.
pub async fn run_fence_contract<H: FenceHarness>(harness: H) {
    raise_on_open_and_refuse_older_epochs(&harness).await;
    fenced_batches_are_all_or_nothing(&harness).await;
    fenced_lifecycle(&harness).await;
    import_keeps_identity_and_offsets(&harness).await;
    remove_forgets_the_name(&harness).await;
    catalog_lists_by_prefix_in_admission_order(&harness).await;
    change_feed_reports_each_name_once(&harness).await;
    runtime_reads_catalog_and_feed(&harness).await;
    {
        let store = open(&harness, 17).await.unwrap();
        assert_feed_matches_catalog(&store).await;
        let _ = store.close().await;
    }
    if harness.concurrent() {
        deposed_handle_is_refused_inside_its_transaction(&harness).await;
        racing_writer_never_lands_after_replay(&harness).await;
        deposed_runtime_stops(&harness).await;
    }
}

async fn raise_on_open_and_refuse_older_epochs<H: FenceHarness>(harness: &H) {
    let first = open(harness, 3).await.unwrap();
    assert_eq!(first.epoch(), FenceEpoch(3));
    assert_eq!(first.fence().await.unwrap(), FenceEpoch(3));
    let key = first.create_if_absent(&id("fence/open")).await.unwrap();
    first.append_atomic(&key, event("e1", b"1")).await.unwrap();
    first.close().await.unwrap();

    // Opening below the fence is refused before the handle can read or write.
    assert!(matches!(
        open(harness, 2).await,
        Err(Error::Deposed {
            fence: FenceEpoch(3)
        })
    ));
    // The same epoch may open again (one leader, a second handle).
    let same = open(harness, 3).await.unwrap();
    same.close().await.unwrap();

    let second = open(harness, 4).await.unwrap();
    assert_eq!(second.fence().await.unwrap(), FenceEpoch(4));
    // Raise, then replay: the new leader sees the old leader's write.
    assert_eq!(second.bounds(&key).await.unwrap().tail.offset, 1);
    second.close().await.unwrap();
    assert!(matches!(
        open(harness, 3).await,
        Err(Error::Deposed {
            fence: FenceEpoch(4)
        })
    ));
}

async fn fenced_batches_are_all_or_nothing<H: FenceHarness>(harness: &H) {
    let store = open(harness, 10).await.unwrap();
    let a = store.create_if_absent(&id("fence/batch-a")).await.unwrap();
    let b = store.create_if_absent(&id("fence/batch-b")).await.unwrap();
    let applied = store
        .append_fenced(&batch(vec![
            (a.clone(), event("a1", b"a1")),
            (b.clone(), event("b1", b"b1")),
            (a.clone(), event("a2", b"a2")),
            (a.clone(), event("a1", b"a1")),
        ]))
        .await
        .unwrap()
        .applied()
        .expect("batch applies");
    let offsets: Vec<_> = applied
        .iter()
        .map(|receipt| (receipt.record.cursor.offset, receipt.kind))
        .collect();
    assert_eq!(
        offsets,
        vec![
            (1, AppendKind::Inserted),
            (1, AppendKind::Inserted),
            (2, AppendKind::Inserted),
            (1, AppendKind::Deduplicated),
        ]
    );
    // An exact retry of the whole batch changes nothing.
    let retry = store
        .append_fenced(&batch(vec![
            (a.clone(), event("a1", b"a1")),
            (b.clone(), event("b1", b"b1")),
        ]))
        .await
        .unwrap()
        .applied()
        .unwrap();
    assert!(retry
        .iter()
        .all(|receipt| receipt.kind == AppendKind::Deduplicated));

    // A stale identity anywhere refuses the whole batch.
    let stale = StreamKey {
        id: b.id.clone(),
        incarnation: IncarnationId([7; 16]),
    };
    match store
        .append_fenced(&batch(vec![
            (a.clone(), event("a3", b"a3")),
            (stale, event("b2", b"b2")),
        ]))
        .await
        .unwrap()
    {
        Fenced::Stale(stale) => {
            assert_eq!(stale.index, 1);
            assert_eq!(stale.current, Some(StreamAvailability::Active(b.clone())));
        }
        other => panic!("expected stale, got {other:?}"),
    }
    let missing = StreamKey {
        id: id("fence/batch-missing"),
        incarnation: IncarnationId([8; 16]),
    };
    assert_eq!(
        store
            .append_fenced(&batch(vec![(missing, event("m", b"m"))]))
            .await
            .unwrap(),
        Fenced::Stale(StaleWrite {
            index: 0,
            current: None
        })
    );
    // A conflicting retry refuses the whole batch with the conflict.
    assert!(matches!(
        store
            .append_fenced(&batch(vec![
                (a.clone(), event("a3", b"a3")),
                (b.clone(), event("b1", b"different")),
            ]))
            .await,
        Err(Error::IdempotencyConflict { .. })
    ));
    assert_eq!(store.bounds(&a).await.unwrap().tail.offset, 2);
    assert_eq!(store.bounds(&b).await.unwrap().tail.offset, 1);
    assert_eq!(
        read_all(&store, &a)
            .await
            .iter()
            .map(|record| record.event.id.as_str().to_owned())
            .collect::<Vec<_>>(),
        vec!["a1", "a2"]
    );
    store.close().await.unwrap();
}

async fn fenced_lifecycle<H: FenceHarness>(harness: &H) {
    let store = open(harness, 11).await.unwrap();
    let key = store.create_if_absent(&id("fence/life")).await.unwrap();
    store.append_atomic(&key, event("x", b"x")).await.unwrap();
    let reset = LifecycleRequest {
        operation_id: LifecycleOperationId::new("fence-life-reset").unwrap(),
        expected: key.clone(),
        action: LifecycleAction::Reset,
    };
    let receipt = store
        .lifecycle_fenced(reset.clone())
        .await
        .unwrap()
        .applied()
        .unwrap();
    let replacement = receipt.replacement.clone().unwrap();
    // An exact retry returns the same receipt.
    assert_eq!(
        store.lifecycle_fenced(reset).await.unwrap(),
        Fenced::Applied(receipt)
    );
    let stale = LifecycleRequest {
        operation_id: LifecycleOperationId::new("fence-life-stale").unwrap(),
        expected: key,
        action: LifecycleAction::Delete,
    };
    assert_eq!(
        store.lifecycle_fenced(stale).await.unwrap(),
        Fenced::Stale(StaleWrite {
            index: 0,
            current: Some(StreamAvailability::Active(replacement.clone())),
        })
    );
    let delete = LifecycleRequest {
        operation_id: LifecycleOperationId::new("fence-life-delete").unwrap(),
        expected: replacement.clone(),
        action: LifecycleAction::Delete,
    };
    assert!(matches!(
        store.lifecycle_fenced(delete).await.unwrap(),
        Fenced::Applied(LifecycleReceipt {
            replacement: None,
            ..
        })
    ));
    assert!(matches!(
        store.find_stream(&replacement.id).await,
        Err(Error::StreamUnavailable { .. })
    ));
    store.close().await.unwrap();
}

async fn import_keeps_identity_and_offsets<H: FenceHarness>(harness: &H) {
    let store = open(harness, 12).await.unwrap();
    let key = StreamKey {
        id: id("fence/import"),
        incarnation: IncarnationId([5; 16]),
    };
    let first = StreamImport {
        stream: key.clone(),
        after: 0,
        events: vec![event("i1", b"one"), event("i2", b"two")],
    };
    let bounds = store
        .import_stream(&first)
        .await
        .unwrap()
        .applied()
        .unwrap();
    assert_eq!(bounds.tail, Cursor::new(key.clone(), 2));
    assert_eq!(store.find_stream(&key.id).await.unwrap(), Some(key.clone()));
    // A retried first chunk finds the name taken.
    assert_eq!(
        store.import_stream(&first).await.unwrap(),
        Fenced::Stale(StaleWrite {
            index: 0,
            current: Some(StreamAvailability::Active(key.clone())),
        })
    );
    // A chunk must start at the current tail.
    let gap = StreamImport {
        stream: key.clone(),
        after: 1,
        events: vec![event("i3", b"three")],
    };
    assert!(matches!(
        store.import_stream(&gap).await.unwrap(),
        Fenced::Stale(_)
    ));
    let next = StreamImport {
        after: 2,
        ..gap.clone()
    };
    assert_eq!(
        store
            .import_stream(&next)
            .await
            .unwrap()
            .applied()
            .unwrap()
            .tail
            .offset,
        3
    );
    let records = read_all(&store, &key).await;
    assert_eq!(
        records
            .iter()
            .map(|record| (record.cursor.offset, record.event.id.as_str().to_owned()))
            .collect::<Vec<_>>(),
        vec![(1, "i1".into()), (2, "i2".into()), (3, "i3".into())]
    );
    // An imported stream keeps exact-retry identity.
    assert_eq!(
        store
            .append_atomic(&key, event("i2", b"two"))
            .await
            .unwrap()
            .kind,
        AppendKind::Deduplicated
    );
    // Events repeated inside one chunk, or already in the stream, are refused.
    assert!(matches!(
        store
            .import_stream(&StreamImport {
                stream: key.clone(),
                after: 3,
                events: vec![event("i4", b"4"), event("i4", b"4")],
            })
            .await,
        Err(Error::IdempotencyConflict { .. })
    ));
    assert!(matches!(
        store
            .import_stream(&StreamImport {
                stream: key.clone(),
                after: 3,
                events: vec![event("i1", b"one")],
            })
            .await,
        Err(Error::IdempotencyConflict { .. })
    ));
    assert_eq!(store.bounds(&key).await.unwrap().tail.offset, 3);
    store.close().await.unwrap();
}

async fn remove_forgets_the_name<H: FenceHarness>(harness: &H) {
    let store = open(harness, 13).await.unwrap();
    let key = store.create_if_absent(&id("fence/remove")).await.unwrap();
    store.append_atomic(&key, event("r1", b"1")).await.unwrap();
    let stale = StreamKey {
        id: key.id.clone(),
        incarnation: IncarnationId([9; 16]),
    };
    assert!(matches!(
        store.remove_stream(&stale).await.unwrap(),
        Fenced::Stale(_)
    ));
    assert_eq!(
        store.remove_stream(&key).await.unwrap(),
        Fenced::Applied(())
    );
    assert_eq!(store.find_stream(&key.id).await.unwrap(), None);
    assert!(matches!(
        store.remove_stream(&key).await.unwrap(),
        Fenced::Stale(StaleWrite { current: None, .. })
    ));
    // The old identity stays held until cleanup reclaims the lifetime.
    let imported = StreamImport {
        stream: key.clone(),
        after: 0,
        events: vec![event("r1", b"1")],
    };
    assert_eq!(
        store.import_stream(&imported).await.unwrap(),
        Fenced::Stale(StaleWrite {
            index: 0,
            current: Some(StreamAvailability::Unavailable(key.clone())),
        })
    );

    // A deleted name can be removed too.
    let gone = store
        .create_if_absent(&id("fence/remove-deleted"))
        .await
        .unwrap();
    store
        .change_lifecycle(LifecycleRequest {
            operation_id: LifecycleOperationId::new("fence-remove-delete").unwrap(),
            expected: gone.clone(),
            action: LifecycleAction::Delete,
        })
        .await
        .unwrap();
    assert_eq!(
        store.remove_stream(&gone).await.unwrap(),
        Fenced::Applied(())
    );
    let fresh = store.create_if_absent(&gone.id).await.unwrap();
    assert_ne!(fresh, gone);

    // Removed lifetimes are reclaimed by ordinary cleanup.
    let limits = CleanupLimits {
        max_records: 64,
        max_bytes: 4 * 1024 * 1024,
    };
    let mut rounds = 0;
    while store
        .cleanup_retired(limits)
        .await
        .unwrap()
        .stream
        .is_some()
    {
        rounds += 1;
        assert!(rounds < 64, "cleanup must finish");
    }
    // Then the name takes the old identity again, for example in a restore.
    assert!(matches!(
        store.import_stream(&imported).await.unwrap(),
        Fenced::Applied(_)
    ));
    assert_eq!(store.find_stream(&key.id).await.unwrap(), Some(key.clone()));
    store.close().await.unwrap();
}

async fn catalog_lists_by_prefix_in_admission_order<H: FenceHarness>(harness: &H) {
    let store = open(harness, 14).await.unwrap();
    let first = store.create_if_absent(&id("cat:a/1")).await.unwrap();
    let other = store.create_if_absent(&id("cat;b")).await.unwrap();
    let second = store.create_if_absent(&id("cat:a/2")).await.unwrap();
    let third = store.create_if_absent(&id("cat:a/3")).await.unwrap();
    // Reset gives the name a new, later position.
    let reset = store
        .change_lifecycle(LifecycleRequest {
            operation_id: LifecycleOperationId::new("cat-reset").unwrap(),
            expected: first.clone(),
            action: LifecycleAction::Reset,
        })
        .await
        .unwrap()
        .replacement
        .unwrap();
    // Deleted names are not listed.
    store
        .change_lifecycle(LifecycleRequest {
            operation_id: LifecycleOperationId::new("cat-delete").unwrap(),
            expected: third,
            action: LifecycleAction::Delete,
        })
        .await
        .unwrap();
    let mut listed = Vec::new();
    let mut after = 0;
    loop {
        let page = store.streams("cat:a/", after, 1).await.unwrap();
        assert!(page.streams.len() <= 1);
        if let Some(last) = page.streams.last() {
            assert!(last.position > after);
            after = last.position;
        }
        listed.extend(page.streams.into_iter().map(|listing| listing.stream));
        if page.complete {
            break;
        }
    }
    assert_eq!(listed, vec![second, reset]);
    let all = store.streams("cat", 0, 16).await.unwrap();
    assert!(all.complete);
    assert_eq!(all.streams.len(), 3);
    assert!(all.streams.iter().any(|listing| listing.stream == other));
    assert!(store.streams("cat", 0, 0).await.is_err());
    assert!(store
        .streams("nothing-here/", 0, 8)
        .await
        .unwrap()
        .streams
        .is_empty());
    store.close().await.unwrap();
}

async fn change_feed_reports_each_name_once<H: FenceHarness>(harness: &H) {
    let store = open(harness, 15).await.unwrap();
    let start = store.changes_since(Revision(0), 1024).await.unwrap();
    assert!(start.complete);
    let mark = start.through;
    let mut wake = store.wake();
    let key = store.create_if_absent(&id("feed/one")).await.unwrap();
    assert!(
        wake.wait(Duration::from_secs(5)).await,
        "a local write wakes"
    );
    store.append_atomic(&key, event("f1", b"1")).await.unwrap();
    store.append_atomic(&key, event("f2", b"2")).await.unwrap();
    let other = store.create_if_absent(&id("feed/two")).await.unwrap();
    let page = store.changes_since(mark, 1024).await.unwrap();
    assert!(page.complete);
    assert_eq!(
        page.changes
            .iter()
            .map(|change| (change.stream.clone(), change.active, change.tail))
            .collect::<Vec<_>>(),
        vec![(key.clone(), true, 2), (other.clone(), true, 0)]
    );
    assert!(page.changes[0].revision < page.changes[1].revision);
    assert!(page.through >= page.changes[1].revision);
    // Nothing new after `through`.
    let quiet = store.changes_since(page.through, 16).await.unwrap();
    assert!(quiet.changes.is_empty() && quiet.complete);
    assert_eq!(quiet.through, page.through);

    // Paging returns every change exactly once.
    let paged_one = store.changes_since(mark, 1).await.unwrap();
    assert!(!paged_one.complete);
    assert_eq!(paged_one.changes.len(), 1);
    let paged_two = store.changes_since(paged_one.through, 1).await.unwrap();
    assert_eq!(paged_two.changes[0].stream, other);

    // Delete and remove show up as inactive.
    store
        .change_lifecycle(LifecycleRequest {
            operation_id: LifecycleOperationId::new("feed-delete").unwrap(),
            expected: key.clone(),
            action: LifecycleAction::Delete,
        })
        .await
        .unwrap();
    store.remove_stream(&other).await.unwrap();
    let ended = store.changes_since(page.through, 16).await.unwrap();
    assert_eq!(
        ended
            .changes
            .iter()
            .map(|change| (change.stream.clone(), change.active))
            .collect::<Vec<_>>(),
        vec![(key, false), (other, false)]
    );
    store.close().await.unwrap();
}

async fn deposed_handle_is_refused_inside_its_transaction<H: FenceHarness>(harness: &H) {
    let old = open(harness, 20).await.unwrap();
    let key = old.create_if_absent(&id("fence/deposed")).await.unwrap();
    old.append_atomic(&key, event("d1", b"1")).await.unwrap();
    let new = open(harness, 21).await.unwrap();
    let deposed = FenceEpoch(21);
    assert!(matches!(
        old.append_atomic(&key, event("d2", b"2")).await,
        Err(Error::Deposed { fence }) if fence == deposed
    ));
    assert!(matches!(
        old.create_if_absent(&id("fence/deposed-new")).await,
        Err(Error::Deposed { .. })
    ));
    assert_eq!(
        old.append_fenced(&batch(vec![(key.clone(), event("d2", b"2"))]))
            .await
            .unwrap(),
        Fenced::Deposed { fence: deposed }
    );
    assert_eq!(
        old.lifecycle_fenced(LifecycleRequest {
            operation_id: LifecycleOperationId::new("deposed-reset").unwrap(),
            expected: key.clone(),
            action: LifecycleAction::Reset,
        })
        .await
        .unwrap(),
        Fenced::Deposed { fence: deposed }
    );
    assert_eq!(
        old.import_stream(&StreamImport {
            stream: StreamKey {
                id: id("fence/deposed-import"),
                incarnation: IncarnationId([1; 16]),
            },
            after: 0,
            events: vec![event("x", b"x")],
        })
        .await
        .unwrap(),
        Fenced::Deposed { fence: deposed }
    );
    assert_eq!(
        old.remove_stream(&key).await.unwrap(),
        Fenced::Deposed { fence: deposed }
    );
    assert_eq!(old.fence().await.unwrap(), deposed);
    // The new leader's history holds only what was written before it opened.
    assert_eq!(new.bounds(&key).await.unwrap().tail.offset, 1);
    assert_eq!(
        new.find_stream(&id("fence/deposed-new")).await.unwrap(),
        None
    );
    new.append_atomic(&key, event("d2", b"2")).await.unwrap();
    let _ = old.close().await;
    new.close().await.unwrap();
}

/// Many writes from the old leader race the new leader's open. Whatever the
/// new leader replays is final: nothing from the old leader lands after it.
async fn racing_writer_never_lands_after_replay<H: FenceHarness>(harness: &H) {
    let old = Arc::new(open(harness, 30).await.unwrap());
    let key = old.create_if_absent(&id("fence/race")).await.unwrap();
    let mut writers = Vec::new();
    for number in 0..48u8 {
        let old = old.clone();
        let key = key.clone();
        writers.push(tokio::spawn(async move {
            old.append_atomic(&key, event(&format!("race-{number}"), &[number]))
                .await
        }));
    }
    tokio::task::yield_now().await;
    let new = open(harness, 31).await.unwrap();
    let replayed = new.bounds(&key).await.unwrap().tail.offset;
    let mut stored = 0u64;
    for writer in writers {
        match writer.await.unwrap() {
            Ok(receipt) => {
                assert_eq!(receipt.kind, AppendKind::Inserted);
                stored += 1;
            }
            Err(Error::Deposed { .. }) => {}
            Err(other) => panic!("unexpected refusal {other:?}"),
        }
    }
    assert_eq!(new.bounds(&key).await.unwrap().tail.offset, replayed);
    assert_eq!(replayed, stored);
    let _ = old.close().await;
    new.close().await.unwrap();
}

async fn deposed_runtime_stops<H: FenceHarness>(harness: &H) {
    let config = RuntimeConfig::default();
    let old = Runtime::<H::Store>::open(harness.options(FenceEpoch(40)), config.clone())
        .await
        .unwrap();
    let key = old.create_stream(&id("fence/runtime")).await.unwrap();
    old.append(&key, event("rt1", b"1")).await.unwrap();
    let mut subscription = old
        .subscribe(
            &key,
            SubscriptionOptions {
                start: StartPosition::Future,
                page: PageLimits {
                    max_records: 16,
                    max_bytes: 1024 * 1024,
                },
                max_lag_records: 100,
                max_lag_duration: Duration::from_secs(30),
                catch_up_grace: Duration::from_secs(5),
            },
        )
        .await
        .unwrap();
    let new = Runtime::<H::Store>::open(harness.options(FenceEpoch(41)), config)
        .await
        .unwrap();
    assert!(matches!(
        old.append(&key, event("rt2", b"2")).await,
        Err(Error::Deposed { .. })
    ));
    // Subscribers learn that another leader owns the history now.
    let ended = tokio::time::timeout(Duration::from_secs(5), subscription.next())
        .await
        .expect("subscription ends");
    assert!(matches!(ended, Some(Err(Error::Deposed { .. }))));
    assert_eq!(new.bounds(&key).await.unwrap().tail.offset, 1);
    new.append(&key, event("rt2", b"2")).await.unwrap();
    drop(subscription);
    let _ = old.shutdown(Duration::from_secs(5)).await;
    new.shutdown(Duration::from_secs(5)).await.unwrap();
}

/// A runtime passes catalog and feed reads through, and its own appends wake
/// feed readers.
async fn runtime_reads_catalog_and_feed<H: FenceHarness>(harness: &H) {
    let runtime =
        Runtime::<H::Store>::open(harness.options(FenceEpoch(16)), RuntimeConfig::default())
            .await
            .unwrap();
    let start = runtime
        .changes_since(Revision(0), MAX_LISTING_PAGE)
        .await
        .unwrap()
        .through;
    let mut wake = runtime.change_wake();
    let key = runtime.create_stream(&id("runtime-feed/a")).await.unwrap();
    runtime.append(&key, event("rf1", b"1")).await.unwrap();
    assert!(
        wake.wait(Duration::from_secs(5)).await,
        "an append wakes readers"
    );
    let listed = runtime.streams("runtime-feed/", 0, 8).await.unwrap();
    assert_eq!(
        listed
            .streams
            .iter()
            .map(|l| l.stream.clone())
            .collect::<Vec<_>>(),
        vec![key.clone()]
    );
    let changes = runtime
        .changes_since(start, MAX_LISTING_PAGE)
        .await
        .unwrap();
    let change = changes
        .changes
        .iter()
        .find(|change| change.stream == key)
        .expect("the append is in the feed");
    assert_eq!(change.tail, 1);
    assert!(change.active);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

/// Read from revision 0, the feed's active names are exactly the catalog,
/// each at its current key and tail. Holds for a fresh store and for one
/// whose feed was filled in by an upgrade.
pub async fn assert_feed_matches_catalog<S: StreamCatalog + ChangeFeed>(store: &S) {
    let mut catalog = Vec::new();
    let mut after = 0;
    loop {
        let page = store.streams("", after, MAX_LISTING_PAGE).await.unwrap();
        after = page
            .streams
            .last()
            .map_or(after, |listing| listing.position);
        catalog.extend(page.streams.into_iter().map(|listing| listing.stream));
        if page.complete {
            break;
        }
    }
    let mut feed = Vec::new();
    let mut revision = Revision(0);
    loop {
        let page = store
            .changes_since(revision, MAX_LISTING_PAGE)
            .await
            .unwrap();
        revision = page.through;
        for change in page.changes {
            feed.retain(|(key, _): &(StreamKey, u64)| key.id != change.stream.id);
            if change.active {
                feed.push((change.stream, change.tail));
            }
        }
        if page.complete {
            break;
        }
    }
    let mut from_feed: Vec<_> = feed.iter().map(|(key, _)| key.clone()).collect();
    from_feed.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
    catalog.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
    assert_eq!(from_feed, catalog, "feed from 0 lists the catalog");
    for (key, tail) in feed {
        assert_eq!(store.bounds(&key).await.unwrap().tail.offset, tail);
    }
}

/// A fenced batch to a stream with a required replica keeps the same backlog
/// accounting as a plain append: a batch that would overflow the backlog is
/// refused whole, and one that fits grows it by every record.
#[cfg(feature = "replication")]
pub async fn fenced_batch_counts_replica_backlog<S, D>(origin: &S, destination: &D)
where
    S: FencedStore + ReplicationOriginStore,
    D: ReplicaBatchDestinationStore,
{
    let key = origin
        .create_if_absent(&id("fence/replicated"))
        .await
        .unwrap();
    let stream = OriginStream {
        origin: origin.origin_identity().await.unwrap(),
        stream: key.clone(),
    };
    let replica = ReplicaId::new("fence-replica").unwrap();
    origin
        .attach_replica(AttachReplica {
            operation_id: ReplicationOperationId::new("fence-attach").unwrap(),
            replica: replica.clone(),
            stream: stream.clone(),
            destination_epoch: destination.destination_epoch().await.unwrap(),
            max_backlog_bytes: 2048,
            max_backlog_age: Duration::from_secs(60),
            start: ReplicaStart::FromBeginning,
        })
        .await
        .unwrap();
    // Each record charges its payload plus 256 bytes: four of 400 bytes need
    // 2,624, more than the 2,048 the replica may hold.
    let big = batch(
        (0..4)
            .map(|n| (key.clone(), event(&format!("big-{n}"), &[1; 400])))
            .collect(),
    );
    assert!(matches!(
        origin.append_fenced(&big).await,
        Err(Error::ReplicaBacklogExceeded { .. })
    ));
    assert_eq!(origin.bounds(&key).await.unwrap().tail.offset, 0);
    let fits = batch(
        (0..2)
            .map(|n| (key.clone(), event(&format!("fits-{n}"), &[1; 400])))
            .collect(),
    );
    assert!(origin
        .append_fenced(&fits)
        .await
        .unwrap()
        .applied()
        .is_some());
    let status = origin.replica_status(&replica, &stream).await.unwrap();
    assert_eq!(status.backlog_records, 2);
}
