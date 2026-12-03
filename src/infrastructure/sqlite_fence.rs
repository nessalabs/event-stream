//! Fence, catalog and change feed for the SQLite store.
//!
//! SQLite keeps an OS file lock for as long as a store is open, so only one
//! handle can write at a time. That handle raised the fence when it opened,
//! and no other process can raise it while the lock is held. So for SQLite
//! "check the fence inside the write" reduces to "check it once at open".
//!
//! The catalog and feed are kept by triggers on the name and lifetime tables,
//! so every code path that creates, appends, resets, deletes or removes a
//! stream records its change without having to remember to.
use super::sqlite::{
    be, corrupt, decode_incarnation, decode_offset, name_row, rollback_error, stage_append,
    stream_row, write_error, SqliteFailureInjection, SqliteOptions,
};
use crate::application::*;
use crate::domain::*;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use tokio::sync::oneshot;

pub(super) enum FenceCommand {
    Fence(oneshot::Sender<Result<FenceEpoch>>),
    Append(
        Vec<(StreamKey, NewEvent)>,
        oneshot::Sender<Result<Fenced<Vec<AppendReceipt>>>>,
    ),
    Import(StreamImport, oneshot::Sender<Result<Fenced<Bounds>>>),
    Remove(StreamKey, oneshot::Sender<Result<Fenced<()>>>),
    Streams(String, u64, usize, oneshot::Sender<Result<StreamPage>>),
    Changes(Revision, usize, oneshot::Sender<Result<ChangePage>>),
}

const ZERO_TAIL: &str = "X'0000000000000000'";

/// Create the fence row, the catalog and its triggers once, and fill the
/// catalog from the names already stored. One transaction, so a crash leaves
/// either all of it or none.
pub(super) fn ensure_fence_extension(conn: &Connection) -> Result<()> {
    let present: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='event_store_fence')",
            [],
            |row| row.get(0),
        )
        .map_err(|e| corrupt("inspect fence schema", e))?;
    if present {
        return Ok(());
    }
    let sql = format!(
        "BEGIN IMMEDIATE;
         CREATE TABLE event_store_fence(singleton INTEGER PRIMARY KEY CHECK(singleton=1),fence INTEGER NOT NULL CHECK(fence>=0),revision INTEGER NOT NULL CHECK(revision>=0),next_position INTEGER NOT NULL CHECK(next_position>=0));
         CREATE TABLE event_stream_catalog(public_id TEXT PRIMARY KEY,incarnation BLOB NOT NULL CHECK(length(incarnation)=16),active INTEGER NOT NULL CHECK(active IN (0,1)),position INTEGER NOT NULL,revision INTEGER NOT NULL,tail BLOB NOT NULL CHECK(length(tail)=8));
         CREATE INDEX event_stream_catalog_revision ON event_stream_catalog(revision);
         CREATE INDEX event_stream_catalog_position ON event_stream_catalog(position);
         INSERT INTO event_stream_catalog(public_id,incarnation,active,position,revision,tail)
           SELECT n.public_id,n.latest_incarnation,n.active_stream_key IS NOT NULL,
                  ROW_NUMBER() OVER (ORDER BY n.active_stream_key IS NULL,n.active_stream_key,n.public_id),
                  0,COALESCE(s.tail,{ZERO_TAIL})
           FROM event_stream_names n LEFT JOIN event_streams s ON s.stream_key=n.active_stream_key;
         INSERT INTO event_store_fence(singleton,fence,revision,next_position)
           VALUES(1,0,0,(SELECT count(*) FROM event_stream_catalog));
         CREATE TRIGGER event_stream_catalog_name_insert AFTER INSERT ON event_stream_names BEGIN
           UPDATE event_store_fence SET revision=revision+1,next_position=next_position+1;
           INSERT INTO event_stream_catalog(public_id,incarnation,active,position,revision,tail)
             SELECT NEW.public_id,NEW.latest_incarnation,NEW.active_stream_key IS NOT NULL,f.next_position,f.revision,
                    COALESCE((SELECT tail FROM event_streams WHERE stream_key=NEW.active_stream_key),{ZERO_TAIL})
             FROM event_store_fence f WHERE f.singleton=1
           ON CONFLICT(public_id) DO UPDATE SET incarnation=excluded.incarnation,active=excluded.active,
             position=excluded.position,revision=excluded.revision,tail=excluded.tail;
         END;
         CREATE TRIGGER event_stream_catalog_name_update AFTER UPDATE ON event_stream_names BEGIN
           UPDATE event_store_fence SET revision=revision+1,
             next_position=next_position+(NEW.latest_incarnation IS NOT OLD.latest_incarnation);
           UPDATE event_stream_catalog SET incarnation=NEW.latest_incarnation,
             active=NEW.active_stream_key IS NOT NULL,
             position=CASE WHEN NEW.latest_incarnation IS NOT OLD.latest_incarnation
                           THEN (SELECT next_position FROM event_store_fence) ELSE position END,
             revision=(SELECT revision FROM event_store_fence),
             tail=COALESCE((SELECT tail FROM event_streams WHERE stream_key=NEW.active_stream_key),{ZERO_TAIL})
           WHERE public_id=NEW.public_id;
         END;
         CREATE TRIGGER event_stream_catalog_name_delete AFTER DELETE ON event_stream_names BEGIN
           UPDATE event_store_fence SET revision=revision+1;
           UPDATE event_stream_catalog SET active=0,tail={ZERO_TAIL},
             revision=(SELECT revision FROM event_store_fence)
           WHERE public_id=OLD.public_id;
         END;
         CREATE TRIGGER event_stream_catalog_tail AFTER UPDATE OF tail ON event_streams
           WHEN NEW.retired=0 AND NEW.tail IS NOT OLD.tail BEGIN
           UPDATE event_store_fence SET revision=revision+1;
           UPDATE event_stream_catalog SET tail=NEW.tail,revision=(SELECT revision FROM event_store_fence)
           WHERE public_id=NEW.public_id AND incarnation=NEW.incarnation;
         END;
         COMMIT;"
    );
    let created = conn.execute_batch(&sql);
    if created.is_err() && !conn.is_autocommit() {
        let _ = conn.execute_batch("ROLLBACK;");
    }
    created.map_err(|e| write_error("create fence schema", e))
}

/// Raise the stored fence to `epoch`, or refuse an epoch below it.
pub(super) fn raise_fence(conn: &mut Connection, epoch: FenceEpoch) -> Result<()> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| write_error("begin fence raise", e))?;
    let current = read_fence(&tx)?;
    if current > epoch {
        return rollback_error(tx, Error::Deposed { fence: current });
    }
    if current < epoch {
        let epoch = i64::try_from(epoch.0)
            .map_err(|_| Error::InvalidConfig("fence epoch is too large".into()))?;
        tx.execute(
            "UPDATE event_store_fence SET fence=?1 WHERE singleton=1",
            params![epoch],
        )
        .map_err(|e| write_error("raise fence", e))?;
    }
    tx.commit()
        .map_err(|e| write_error("commit fence raise", e))
}

fn read_fence(conn: &Connection) -> Result<FenceEpoch> {
    let fence: i64 = conn
        .query_row(
            "SELECT fence FROM event_store_fence WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(|e| corrupt("read fence", e))?;
    u64::try_from(fence)
        .map(FenceEpoch)
        .map_err(|_| Error::StoreCorrupt("fence is negative".into()))
}

/// Returns true when the worker must stop because the connection is unsafe.
pub(super) fn handle_fence_command(
    conn: &mut Connection,
    command: FenceCommand,
    options: &SqliteOptions,
    failure_injection: &mut Option<SqliteFailureInjection>,
) -> bool {
    match command {
        FenceCommand::Fence(tx) => {
            let _ = tx.send(read_fence(conn));
            false
        }
        FenceCommand::Append(items, tx) => {
            let (result, fatal) = append_all(conn, items, options, failure_injection);
            let _ = tx.send(result);
            fatal
        }
        FenceCommand::Import(import, tx) => {
            let (result, fatal) = import_stream(conn, import, options, failure_injection);
            let _ = tx.send(result);
            fatal
        }
        FenceCommand::Remove(stream, tx) => {
            let result = remove_stream(conn, &stream, options);
            let fatal = result.as_ref().is_err_and(Error::ends_runtime);
            let _ = tx.send(result);
            fatal
        }
        FenceCommand::Streams(prefix, after, limit, tx) => {
            let _ = tx.send(streams(conn, &prefix, after, limit));
            false
        }
        FenceCommand::Changes(after, limit, tx) => {
            let _ = tx.send(changes_since(conn, after, limit));
            false
        }
    }
}

pub(super) fn fail_fence_command(command: FenceCommand, error: Error) {
    match command {
        FenceCommand::Fence(tx) => {
            let _ = tx.send(Err(error));
        }
        FenceCommand::Append(_, tx) => {
            let _ = tx.send(Err(error));
        }
        FenceCommand::Import(_, tx) => {
            let _ = tx.send(Err(error));
        }
        FenceCommand::Remove(_, tx) => {
            let _ = tx.send(Err(error));
        }
        FenceCommand::Streams(_, _, _, tx) => {
            let _ = tx.send(Err(error));
        }
        FenceCommand::Changes(_, _, tx) => {
            let _ = tx.send(Err(error));
        }
    }
}

/// End a refused transaction: a stale identity becomes `Stale`, anything
/// else stays an error. The second value says the connection is unsafe.
fn refuse<T>(
    tx: rusqlite::Transaction<'_>,
    index: usize,
    error: Error,
) -> (Result<Fenced<T>>, bool) {
    match rollback_error::<()>(tx, error).unwrap_err() {
        error @ Error::StoreCorrupt(_) => (Err(error), true),
        error => match StaleWrite::from_error(index, error) {
            Ok(stale) => (Ok(Fenced::Stale(stale)), false),
            Err(error) => {
                let fatal = error.ends_runtime();
                (Err(error), fatal)
            }
        },
    }
}

/// Commit, and if the reply is lost, look for the inserted rows: all present
/// means committed, none means rolled back, some means corruption.
fn commit(
    tx: rusqlite::Transaction<'_>,
    failure_injection: &mut Option<SqliteFailureInjection>,
) -> bool {
    match tx.commit() {
        Ok(()) => failure_injection
            .take_if(|injection| {
                matches!(
                    injection,
                    SqliteFailureInjection::AfterCommitAcknowledgementLost
                )
            })
            .is_some(),
        Err(_) => true,
    }
}

fn reconcile<T>(
    conn: &mut Connection,
    lost: bool,
    inserted: &[Arc<Record>],
    applied: T,
    options: &SqliteOptions,
) -> (Result<Fenced<T>>, bool) {
    if !lost {
        return (Ok(Fenced::Applied(applied)), false);
    }
    let unknown = || Error::CommitUnknown {
        event_id: inserted
            .first()
            .map(|record| record.event.id.clone())
            .unwrap_or_else(|| EventId::new("unknown").expect("static identifier")),
    };
    if !conn.is_autocommit() {
        return (Err(unknown()), true);
    }
    let mut present = 0;
    for expected in inserted {
        match super::sqlite::lookup(
            conn,
            &expected.cursor.stream,
            &expected.event.id,
            options.max_record_bytes,
        ) {
            Ok(Some(record)) if record == *expected => present += 1,
            Ok(Some(_)) => {
                return (
                    Err(Error::StoreCorrupt(
                        "reconciled fenced write differs from staged record".into(),
                    )),
                    true,
                )
            }
            Ok(None) => {}
            Err(_) => return (Err(unknown()), true),
        }
    }
    if present == inserted.len() {
        (Ok(Fenced::Applied(applied)), false)
    } else if present == 0 {
        (
            Err(Error::StoreWriteFailed(
                "fenced write commit failed and nothing committed".into(),
            )),
            false,
        )
    } else {
        (
            Err(Error::StoreCorrupt(
                "fenced write reconciliation found a partial transaction".into(),
            )),
            true,
        )
    }
}

use std::sync::Arc;

fn append_all(
    conn: &mut Connection,
    items: Vec<(StreamKey, NewEvent)>,
    options: &SqliteOptions,
    failure_injection: &mut Option<SqliteFailureInjection>,
) -> (Result<Fenced<Vec<AppendReceipt>>>, bool) {
    let tx = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
        Ok(tx) => tx,
        Err(e) => return (Err(write_error("begin fenced batch", e)), false),
    };
    let mut receipts = Vec::with_capacity(items.len());
    let mut inserted = Vec::new();
    for (index, (stream, event)) in items.into_iter().enumerate() {
        match stage_append(&tx, &stream, event, failure_injection, options) {
            Ok(receipt) => {
                if receipt.kind == AppendKind::Inserted {
                    inserted.push(receipt.record.clone());
                }
                receipts.push(receipt);
            }
            Err(error) => return refuse(tx, index, error),
        }
    }
    let lost = commit(tx, failure_injection);
    reconcile(conn, lost, &inserted, receipts, options)
}

fn import_stream(
    conn: &mut Connection,
    import: StreamImport,
    options: &SqliteOptions,
    failure_injection: &mut Option<SqliteFailureInjection>,
) -> (Result<Fenced<Bounds>>, bool) {
    let tx = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
        Ok(tx) => tx,
        Err(e) => return (Err(write_error("begin import", e)), false),
    };
    let stream = &import.stream;
    if import.after == 0 {
        match name_row(&tx, &stream.id) {
            Ok(Some((incarnation, active))) => {
                let current = StreamKey {
                    id: stream.id.clone(),
                    incarnation,
                };
                let current = if active.is_some() {
                    StreamAvailability::Active(current)
                } else {
                    StreamAvailability::Unavailable(current)
                };
                let _ = tx.rollback();
                return (
                    Ok(Fenced::Stale(StaleWrite {
                        index: 0,
                        current: Some(current),
                    })),
                    false,
                );
            }
            Ok(None) => {}
            Err(error) => return refuse(tx, 0, error),
        }
        // A removed lifetime with this identity still waits for cleanup.
        let held: Option<i64> = match tx
            .query_row(
                "SELECT stream_key FROM event_streams WHERE public_id=?1 AND incarnation=?2",
                params![stream.id.as_str(), stream.incarnation.0.as_slice()],
                |row| row.get(0),
            )
            .optional()
        {
            Ok(held) => held,
            Err(e) => return refuse(tx, 0, corrupt("read retired identity", e)),
        };
        if held.is_some() {
            let _ = tx.rollback();
            return (
                Ok(Fenced::Stale(StaleWrite {
                    index: 0,
                    current: Some(StreamAvailability::Unavailable(stream.clone())),
                })),
                false,
            );
        }
        if let Err(e) = tx.execute(
            "INSERT INTO event_streams(public_id,incarnation,floor,tail,retired) VALUES(?1,?2,?3,?3,0)",
            params![stream.id.as_str(), stream.incarnation.0.as_slice(), be(0).as_slice()],
        ) {
            return refuse(tx, 0, write_error("create imported lifetime", e));
        }
        let key = tx.last_insert_rowid();
        if let Err(e) = tx.execute(
            "INSERT INTO event_stream_names(public_id,latest_incarnation,active_stream_key) VALUES(?1,?2,?3)",
            params![stream.id.as_str(), stream.incarnation.0.as_slice(), key],
        ) {
            return refuse(tx, 0, write_error("create imported name", e));
        }
    } else {
        match stream_row(&tx, stream) {
            Ok((_, _, tail)) if tail == import.after => {}
            Ok(_) => {
                let _ = tx.rollback();
                return (
                    Ok(Fenced::Stale(StaleWrite {
                        index: 0,
                        current: Some(StreamAvailability::Active(stream.clone())),
                    })),
                    false,
                );
            }
            Err(error) => return refuse(tx, 0, error),
        }
    }
    let mut inserted = Vec::with_capacity(import.events.len());
    for event in import.events {
        match stage_append(&tx, stream, event, failure_injection, options) {
            Ok(receipt) if receipt.kind == AppendKind::Inserted => inserted.push(receipt.record),
            Ok(receipt) => {
                let event_id = receipt.record.event.id.clone();
                return refuse(tx, 0, Error::IdempotencyConflict { event_id });
            }
            Err(error) => return refuse(tx, 0, error),
        }
    }
    let tail = import.after + inserted.len() as u64;
    let bounds = Bounds {
        floor: Cursor::new(stream.clone(), 0),
        tail: Cursor::new(stream.clone(), tail),
    };
    let lost = commit(tx, failure_injection);
    reconcile(conn, lost, &inserted, bounds, options)
}

fn remove_stream(
    conn: &mut Connection,
    stream: &StreamKey,
    options: &SqliteOptions,
) -> Result<Fenced<()>> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| write_error("begin stream removal", e))?;
    let Some((incarnation, active_key)) = name_row(&tx, &stream.id)? else {
        tx.rollback()
            .map_err(|e| write_error("finish removal lookup", e))?;
        return Ok(Fenced::Stale(StaleWrite {
            index: 0,
            current: None,
        }));
    };
    let current = StreamKey {
        id: stream.id.clone(),
        incarnation,
    };
    if &current != stream {
        tx.rollback()
            .map_err(|e| write_error("finish removal lookup", e))?;
        return Ok(Fenced::Stale(StaleWrite {
            index: 0,
            current: Some(if active_key.is_some() {
                StreamAvailability::Active(current)
            } else {
                StreamAvailability::Unavailable(current)
            }),
        }));
    }
    #[cfg(feature = "replication")]
    if let Some(replica) = tx
        .query_row(
            "SELECT replica_id FROM replication_origin_replicas WHERE public_id=?1 AND incarnation=?2 AND mode=0 LIMIT 1",
            params![stream.id.as_str(), stream.incarnation.0.as_slice()],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|error| corrupt("read removal replica protection", error))?
    {
        return rollback_error(
            tx,
            Error::ReplicaProtectionActive {
                replica: ReplicaId::new(replica)
                    .map_err(|error| Error::StoreCorrupt(error.to_string()))?,
            },
        );
    }
    if let Some(active_key) = active_key {
        stream_row(&tx, stream)?;
        let (count, bytes): (i64, i64) = tx
            .query_row(
                "SELECT retired_lifetime_count,retired_metadata_bytes FROM event_stream_metadata WHERE singleton=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| corrupt("read retired counters", e))?;
        let charge = stream.id.as_str().len() + 256;
        if usize::try_from(count).unwrap_or(usize::MAX) >= options.max_retired_lifetimes
            || usize::try_from(bytes)
                .ok()
                .and_then(|bytes| bytes.checked_add(charge))
                .is_none_or(|total| total > options.max_retired_metadata_bytes)
        {
            return rollback_error(tx, Error::CapacityExceeded);
        }
        let changed = tx
            .execute(
                "UPDATE event_streams SET retired=1 WHERE stream_key=?1 AND retired=0",
                params![active_key],
            )
            .map_err(|e| write_error("retire removed lifetime", e))?;
        if changed != 1 {
            return rollback_error(
                tx,
                Error::StoreCorrupt("active lifetime could not be retired".into()),
            );
        }
        tx.execute(
            "UPDATE event_stream_metadata SET retired_lifetime_count=retired_lifetime_count+1,
                 retired_metadata_bytes=retired_metadata_bytes+?1 WHERE singleton=1",
            params![charge as i64],
        )
        .map_err(|e| write_error("update retired counters", e))?;
    }
    tx.execute(
        "DELETE FROM event_stream_names WHERE public_id=?1",
        params![stream.id.as_str()],
    )
    .map_err(|e| write_error("forget stream name", e))?;
    tx.commit()
        .map_err(|e| write_error("commit stream removal", e))?;
    Ok(Fenced::Applied(()))
}

fn listing_limit(limit: usize) -> Result<i64> {
    validate_listing_limit(limit)?;
    Ok(limit as i64 + 1)
}

fn streams(conn: &Connection, prefix: &str, after: u64, limit: usize) -> Result<StreamPage> {
    let fetch = listing_limit(limit)?;
    let after = i64::try_from(after).unwrap_or(i64::MAX);
    let upper = prefix_upper_bound(prefix);
    let mut statement = conn
        .prepare_cached(
            "SELECT public_id,incarnation,position FROM event_stream_catalog
             WHERE active=1 AND public_id>=?1 AND (?2 IS NULL OR public_id<?2) AND position>?3
             ORDER BY position LIMIT ?4",
        )
        .map_err(|e| corrupt("prepare stream listing", e))?;
    let rows = statement
        .query_map(params![prefix, upper, after, fetch], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .map_err(|e| corrupt("list streams", e))?;
    let mut streams = Vec::new();
    for row in rows {
        let (id, incarnation, position) = row.map_err(|e| corrupt("read stream listing", e))?;
        streams.push(StreamListing {
            stream: StreamKey {
                id: StreamId::new(id)
                    .map_err(|_| Error::StoreCorrupt("listed name is invalid".into()))?,
                incarnation: decode_incarnation(&incarnation)?,
            },
            position: u64::try_from(position)
                .map_err(|_| Error::StoreCorrupt("listing position is negative".into()))?,
        });
    }
    let complete = streams.len() <= limit;
    streams.truncate(limit);
    Ok(StreamPage { streams, complete })
}

fn changes_since(conn: &Connection, after: Revision, limit: usize) -> Result<ChangePage> {
    let fetch = listing_limit(limit)?;
    let mut statement = conn
        .prepare_cached(
            "SELECT public_id,incarnation,active,tail,revision FROM event_stream_catalog
             WHERE revision>?1 ORDER BY revision LIMIT ?2",
        )
        .map_err(|e| corrupt("prepare change listing", e))?;
    let rows = statement
        .query_map(
            params![i64::try_from(after.0).unwrap_or(i64::MAX), fetch],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )
        .map_err(|e| corrupt("list changes", e))?;
    let mut changes = Vec::new();
    for row in rows {
        let (id, incarnation, active, tail, revision) =
            row.map_err(|e| corrupt("read change", e))?;
        changes.push(StreamChange {
            stream: StreamKey {
                id: StreamId::new(id)
                    .map_err(|_| Error::StoreCorrupt("changed name is invalid".into()))?,
                incarnation: decode_incarnation(&incarnation)?,
            },
            active: active == 1,
            tail: decode_offset(&tail)?,
            revision: Revision(
                u64::try_from(revision)
                    .map_err(|_| Error::StoreCorrupt("revision is negative".into()))?,
            ),
        });
    }
    let complete = changes.len() <= limit;
    changes.truncate(limit);
    let through = if complete {
        let current: i64 = conn
            .query_row(
                "SELECT revision FROM event_store_fence WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(|e| corrupt("read revision", e))?;
        Revision(u64::try_from(current).unwrap_or(0).max(after.0))
    } else {
        changes.last().map_or(after, |change| change.revision)
    };
    Ok(ChangePage {
        changes,
        through,
        complete,
    })
}

use super::sqlite::{recv, Command, SqliteStore};
use async_trait::async_trait;

impl SqliteStore {
    async fn fence_call<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<T>>) -> FenceCommand,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.submit(Command::Fence(command(tx)))?;
        recv(rx).await
    }

    fn woken_fenced<T>(&self, result: Result<Fenced<T>>) -> Result<Fenced<T>> {
        if matches!(result, Ok(Fenced::Applied(_))) {
            self.woken(Ok(()))?;
        }
        result
    }
}

#[async_trait]
impl FencedStore for SqliteStore {
    fn epoch(&self) -> FenceEpoch {
        self.fence_epoch()
    }

    async fn fence(&self) -> Result<FenceEpoch> {
        self.fence_call(FenceCommand::Fence).await
    }

    async fn append_fenced(&self, batch: &AppendBatch) -> Result<Fenced<Vec<AppendReceipt>>> {
        if batch.accounted_bytes() > self.limits.record {
            return Err(Error::CapacityExceeded);
        }
        let items = batch
            .items()
            .iter()
            .map(|item| (item.stream.clone(), item.event.clone()))
            .collect();
        let result = self.fence_call(|tx| FenceCommand::Append(items, tx)).await;
        self.woken_fenced(result)
    }

    async fn lifecycle_fenced(
        &self,
        request: LifecycleRequest,
    ) -> Result<Fenced<LifecycleReceipt>> {
        // The OS lock keeps every other writer out while this handle is open,
        // and open raised the fence to this handle's epoch.
        match self.change_lifecycle(request).await {
            Ok(receipt) => Ok(Fenced::Applied(receipt)),
            Err(error) => StaleWrite::from_error(0, error).map(Fenced::Stale),
        }
    }

    async fn import_stream(&self, import: &StreamImport) -> Result<Fenced<Bounds>> {
        import.validate(self.limits.record)?;
        let import = import.clone();
        let result = self.fence_call(|tx| FenceCommand::Import(import, tx)).await;
        self.woken_fenced(result)
    }

    async fn remove_stream(&self, stream: &StreamKey) -> Result<Fenced<()>> {
        let stream = stream.clone();
        let result = self.fence_call(|tx| FenceCommand::Remove(stream, tx)).await;
        self.woken_fenced(result)
    }
}

#[async_trait]
impl StreamCatalog for SqliteStore {
    async fn streams(&self, prefix: &str, after: u64, limit: usize) -> Result<StreamPage> {
        validate_listing_limit(limit)?;
        let prefix = prefix.to_owned();
        self.fence_call(|tx| FenceCommand::Streams(prefix, after, limit, tx))
            .await
    }
}

#[async_trait]
impl ChangeFeed for SqliteStore {
    async fn changes_since(&self, after: Revision, limit: usize) -> Result<ChangePage> {
        validate_listing_limit(limit)?;
        self.fence_call(|tx| FenceCommand::Changes(after, limit, tx))
            .await
    }

    fn wake(&self) -> ChangeWake {
        self.change_wake()
    }
}
