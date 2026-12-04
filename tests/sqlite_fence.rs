#![cfg(feature = "sqlite")]

mod common;

use event_stream::infrastructure::{SqliteOptions, SqliteStore};
use event_stream::*;
use rusqlite::Connection;
use std::path::PathBuf;

fn temp_db(label: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("event-stream-{label}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    (dir.join("events.sqlite3"), dir)
}

struct SqliteFence(PathBuf);

impl common::fence::FenceHarness for SqliteFence {
    type Store = SqliteStore;
    fn options(&self, epoch: FenceEpoch) -> SqliteOptions {
        SqliteOptions {
            fence: epoch,
            ..SqliteOptions::new(&self.0)
        }
    }
    fn concurrent(&self) -> bool {
        false
    }
}

#[tokio::test]
async fn sqlite_store_passes_fence_contract() {
    let (path, dir) = temp_db("fence-contract");
    common::fence::run_fence_contract(SqliteFence(path)).await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn fence_survives_restart_and_catalog_fills_for_an_older_store() {
    let (path, dir) = temp_db("fence-upgrade");
    let store = SqliteStore::open(SqliteOptions::new(&path)).await.unwrap();
    let first = store
        .create_if_absent(&StreamId::new("old:a").unwrap())
        .await
        .unwrap();
    let second = store
        .create_if_absent(&StreamId::new("old:b").unwrap())
        .await
        .unwrap();
    store
        .append_atomic(&second, common::event("e1", b"1"))
        .await
        .unwrap();
    store.close().await.unwrap();

    // A store written before the fence existed has none of its tables.
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "DROP TRIGGER event_stream_catalog_name_insert;
         DROP TRIGGER event_stream_catalog_name_update;
         DROP TRIGGER event_stream_catalog_name_delete;
         DROP TRIGGER event_stream_catalog_tail;
         DROP TABLE event_stream_catalog;
         DROP TABLE event_store_fence;",
    )
    .unwrap();
    drop(conn);

    let store = SqliteStore::open(SqliteOptions {
        fence: FenceEpoch(2),
        ..SqliteOptions::new(&path)
    })
    .await
    .unwrap();
    let listed = store.streams("old:", 0, 16).await.unwrap();
    assert_eq!(
        listed
            .streams
            .iter()
            .map(|listing| listing.stream.clone())
            .collect::<Vec<_>>(),
        vec![first, second.clone()]
    );
    // A follower starting from 0 sees the streams that existed before the
    // upgrade, each at its own revision.
    common::fence::assert_feed_matches_catalog(&store).await;
    let third = store
        .create_if_absent(&StreamId::new("old:c").unwrap())
        .await
        .unwrap();
    let listed = store.streams("old:", 0, 16).await.unwrap();
    assert_eq!(listed.streams.last().unwrap().stream, third);
    store.close().await.unwrap();

    // The fence is durable: a restarted older leader is refused.
    assert!(matches!(
        SqliteStore::open(SqliteOptions::new(&path)).await,
        Err(Error::Deposed {
            fence: FenceEpoch(2)
        })
    ));
    let store = SqliteStore::open(SqliteOptions {
        fence: FenceEpoch(2),
        ..SqliteOptions::new(&path)
    })
    .await
    .unwrap();
    assert_eq!(store.bounds(&second).await.unwrap().tail.offset, 1);
    store.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn the_feed_sees_writes_from_the_grouped_append_path() {
    let (path, dir) = temp_db("fence-grouped");
    let store = SqliteStore::open(SqliteOptions::new(&path)).await.unwrap();
    let key = store
        .create_if_absent(&StreamId::new("grouped").unwrap())
        .await
        .unwrap();
    let mark = store.changes_since(Revision(0), 16).await.unwrap().through;
    let batch = AppendBatch::new(
        vec![
            AppendRequest {
                stream: key.clone(),
                event: common::event("g1", b"1"),
            },
            AppendRequest {
                stream: key.clone(),
                event: common::event("g2", b"2"),
            },
        ],
        AppendBatchLimits {
            max_records: 2,
            max_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    assert!(store.append_batch(&batch).await.iter().all(Result::is_ok));
    let page = store.changes_since(mark, 16).await.unwrap();
    assert_eq!(page.changes.len(), 1);
    assert_eq!(page.changes[0].tail, 2);
    store.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(feature = "replication")]
#[tokio::test]
async fn sqlite_fenced_batch_counts_replica_backlog() {
    let (path, dir) = temp_db("fence-replicated");
    let origin = SqliteStore::open(SqliteOptions::new(&path)).await.unwrap();
    let destination = event_stream::infrastructure::MemoryStore::open(
        event_stream::infrastructure::MemoryStoreOptions::default(),
    )
    .await
    .unwrap();
    common::fence::fenced_batch_counts_replica_backlog(&origin, &destination).await;
    origin.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
