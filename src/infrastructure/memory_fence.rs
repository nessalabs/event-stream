//! Fence, catalog and change feed for the in-memory store.
//!
//! The store's mutex is its transaction. Every operation takes it through
//! `MemoryStore::lock`, which refuses a deposed handle, so a fence raised by
//! another handle stops this one at its next operation.
use super::memory::{MemoryStore, State, StreamEntry, StreamHistory};
use crate::application::*;
use crate::domain::*;
use async_trait::async_trait;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// The replication clock reading a planned record commits with. Without the
/// replication feature there is nothing to record.
#[cfg(feature = "replication")]
type ReplicationNow = DurableTimestampMillis;
#[cfg(not(feature = "replication"))]
type ReplicationNow = ();

/// Per stream in one batch: planned tail, planned events, and bytes charged.
type Planned = HashMap<StreamId, (u64, HashMap<EventId, NewEvent>, usize)>;

/// Store-wide revision, each name's latest change, and admission positions.
#[derive(Debug, Default)]
pub(super) struct Feed {
    revision: u64,
    latest: HashMap<StreamId, StreamChange>,
    by_revision: BTreeMap<u64, StreamId>,
    next_position: u64,
    positions: HashMap<StreamId, u64>,
    by_position: BTreeMap<u64, StreamId>,
    /// A change was recorded that readers have not been woken for yet.
    pub(super) unannounced: bool,
}

impl State {
    /// What admitting this name adds to `stream_metadata_bytes`. A name is
    /// charged once, the first time the store holds it, and keeps its charge
    /// for as long as the change feed remembers it, which is for good. So a
    /// name removed and created again costs nothing more, and distinct
    /// removed names cannot pile up past the configured budget.
    pub(super) fn name_charge(&self, id: &StreamId) -> usize {
        if self.feed.latest.contains_key(id) {
            0
        } else {
            id.as_str().len() + 256
        }
    }

    /// Give the name's new active lifetime the next admission position.
    pub(super) fn admit(&mut self, id: &StreamId) {
        self.unadmit(id);
        self.feed.next_position += 1;
        let position = self.feed.next_position;
        self.feed.positions.insert(id.clone(), position);
        self.feed.by_position.insert(position, id.clone());
    }

    pub(super) fn unadmit(&mut self, id: &StreamId) {
        if let Some(position) = self.feed.positions.remove(id) {
            self.feed.by_position.remove(&position);
        }
    }

    /// Take the next revision for the name's current state.
    pub(super) fn record_change(&mut self, id: &StreamId) {
        let (stream, active, tail) = match self.streams.get(id) {
            Some(StreamEntry::Active(history)) => (history.key.clone(), true, history.tail),
            Some(StreamEntry::Unavailable(last)) => (last.clone(), false, 0),
            None => match self.feed.latest.get(id) {
                Some(previous) => (previous.stream.clone(), false, 0),
                None => return,
            },
        };
        self.record_change_of(stream, active, tail);
    }

    fn record_change_of(&mut self, stream: StreamKey, active: bool, tail: u64) {
        self.feed.revision += 1;
        self.feed.unannounced = true;
        let revision = Revision(self.feed.revision);
        let id = stream.id.clone();
        if let Some(previous) = self.feed.latest.insert(
            id.clone(),
            StreamChange {
                stream,
                active,
                tail,
                revision,
            },
        ) {
            self.feed.by_revision.remove(&previous.revision.0);
        }
        self.feed.by_revision.insert(revision.0, id);
    }
}

impl MemoryStore {
    /// Raise the shared fence to this handle's epoch, or refuse the handle.
    pub(super) fn raise_fence(&self) -> Result<()> {
        let mut state = self.lock_any()?;
        if state.fence > self.epoch {
            return Err(Error::Deposed { fence: state.fence });
        }
        state.fence = self.epoch;
        Ok(())
    }

    /// Run a fenced write. A deposed handle gets `Deposed`, not an error.
    fn fenced<T>(&self, write: impl FnOnce(&mut State) -> Result<Fenced<T>>) -> Result<Fenced<T>> {
        let mut state = match self.lock() {
            Ok(state) => state,
            Err(Error::Deposed { fence }) => return Ok(Fenced::Deposed { fence }),
            Err(error) => return Err(error),
        };
        if state.closed {
            return Err(Error::Closed);
        }
        write(&mut state)
    }

    /// The one rule for whether a fenced write may add plain records to a
    /// history: not while it uses retry generations.
    #[allow(unused_variables)]
    fn plain_write_allowed(history: &StreamHistory) -> Result<()> {
        #[cfg(feature = "retention")]
        if !matches!(history.retry_policy, RetryPolicyState::Lifetime) {
            return Err(Error::RetryPolicyRequired);
        }
        Ok(())
    }

    /// Check the stream's replicas can take `charged` more bytes (everything
    /// this write adds to the stream so far), as a plain append does.
    #[allow(unused_variables)]
    fn replication_preflight(
        &self,
        state: &State,
        stream: &StreamKey,
        charged: usize,
    ) -> Result<ReplicationNow> {
        #[cfg(feature = "replication")]
        return self.preflight_replication_append(state, stream, charged);
        #[cfg(not(feature = "replication"))]
        Ok(())
    }

    /// Check one append against the store and the batch so far, changing
    /// nothing. Returns the offset it would take, or `None` for an exact retry.
    fn plan_append(
        &self,
        state: &State,
        planned: &mut Planned,
        stream: &StreamKey,
        event: &NewEvent,
        charge: &mut (usize, usize),
    ) -> Result<Option<(u64, ReplicationNow)>> {
        if event.accounted_bytes() > self.options.max_record_bytes {
            return Err(Error::PayloadTooLarge);
        }
        let history = Self::history(state, stream)?;
        Self::plain_write_allowed(history)?;
        let (tail, pending, charged) = planned
            .entry(stream.id.clone())
            .or_insert_with(|| (history.tail, HashMap::new(), 0));
        let same =
            |stored: &NewEvent| stored.schema == event.schema && stored.payload == event.payload;
        if let Some(offset) = history.event_offsets.get(&event.id) {
            let stored = &history.records[offset].event;
            return if same(stored) {
                Ok(None)
            } else {
                Err(Error::IdempotencyConflict {
                    event_id: event.id.clone(),
                })
            };
        }
        if let Some(stored) = pending.get(&event.id) {
            return if same(stored) {
                Ok(None)
            } else {
                Err(Error::IdempotencyConflict {
                    event_id: event.id.clone(),
                })
            };
        }
        let offset = tail.checked_add(1).ok_or(Error::OffsetOverflow)?;
        let stored_bytes = event
            .accounted_bytes()
            .checked_add(256)
            .ok_or(Error::CapacityExceeded)?;
        charge.0 += 1;
        charge.1 = charge
            .1
            .checked_add(stored_bytes)
            .ok_or(Error::CapacityExceeded)?;
        if state.history_records + charge.0 > self.options.max_history_records
            || state
                .history_bytes
                .checked_add(charge.1)
                .is_none_or(|total| total > self.options.max_history_bytes)
        {
            return Err(Error::CapacityExceeded);
        }
        let stream_charge = charged
            .checked_add(stored_bytes)
            .ok_or(Error::CapacityExceeded)?;
        let now = self.replication_preflight(state, stream, stream_charge)?;
        *charged = stream_charge;
        *tail = offset;
        pending.insert(event.id.clone(), event.clone());
        Ok(Some((offset, now)))
    }

    /// Store one planned record. Planning already checked every condition.
    #[allow(unused_variables)]
    fn put_record(
        state: &mut State,
        stream: &StreamKey,
        offset: u64,
        event: NewEvent,
        now: ReplicationNow,
    ) -> Arc<Record> {
        let stored_bytes = event.accounted_bytes() + 256;
        let record = Arc::new(Record {
            cursor: Cursor::new(stream.clone(), offset),
            event,
        });
        let Some(StreamEntry::Active(history)) = state.streams.get_mut(&stream.id) else {
            unreachable!("planned append targets an active stream");
        };
        history
            .event_offsets
            .insert(record.event.id.clone(), offset);
        history.records.insert(offset, record.clone());
        history.tail = offset;
        #[cfg(feature = "retention")]
        {
            history.logical_bytes += stored_bytes as u64;
        }
        state.history_records += 1;
        state.history_bytes += stored_bytes;
        #[cfg(feature = "replication")]
        Self::apply_replication_append(state, stream, offset, stored_bytes, now);
        record
    }

    fn existing_record(state: &State, stream: &StreamKey, id: &EventId) -> Option<Arc<Record>> {
        match state.streams.get(&stream.id) {
            Some(StreamEntry::Active(history)) => history
                .event_offsets
                .get(id)
                .and_then(|offset| history.records.get(offset).cloned()),
            _ => None,
        }
    }
}

#[async_trait]
impl FencedStore for MemoryStore {
    fn epoch(&self) -> FenceEpoch {
        self.epoch
    }

    async fn fence(&self) -> Result<FenceEpoch> {
        Ok(self.lock_any()?.fence)
    }

    async fn append_fenced(&self, batch: &AppendBatch) -> Result<Fenced<Vec<AppendReceipt>>> {
        self.fenced(|state| {
            let mut planned = HashMap::new();
            let mut charge = (0, 0);
            let mut plan = Vec::with_capacity(batch.items().len());
            for (index, item) in batch.items().iter().enumerate() {
                match self.plan_append(state, &mut planned, &item.stream, &item.event, &mut charge)
                {
                    Ok(offset) => plan.push(offset),
                    Err(error) => {
                        return StaleWrite::from_error(index, error).map(Fenced::Stale);
                    }
                }
            }
            let mut receipts = Vec::with_capacity(plan.len());
            let mut changed = Vec::new();
            for (item, offset) in batch.items().iter().zip(plan) {
                let receipt = match offset {
                    Some((offset, now)) => {
                        changed.push(item.stream.id.clone());
                        AppendReceipt {
                            record: Self::put_record(
                                state,
                                &item.stream,
                                offset,
                                item.event.clone(),
                                now,
                            ),
                            kind: AppendKind::Inserted,
                        }
                    }
                    None => AppendReceipt {
                        record: Self::existing_record(state, &item.stream, &item.event.id)
                            .ok_or_else(|| {
                                Error::StoreCorrupt("planned retry has no stored record".into())
                            })?,
                        kind: AppendKind::Deduplicated,
                    },
                };
                receipts.push(receipt);
            }
            changed.sort();
            changed.dedup();
            for id in &changed {
                state.record_change(id);
            }
            Ok(Fenced::Applied(receipts))
        })
    }

    async fn lifecycle_fenced(
        &self,
        request: LifecycleRequest,
    ) -> Result<Fenced<LifecycleReceipt>> {
        // The lifecycle write takes the same lock, so the fence is checked
        // in the same critical section that changes the stream.
        match self.change_lifecycle(request).await {
            Ok(receipt) => Ok(Fenced::Applied(receipt)),
            Err(Error::Deposed { fence }) => Ok(Fenced::Deposed { fence }),
            Err(error) => StaleWrite::from_error(0, error).map(Fenced::Stale),
        }
    }

    async fn import_stream(&self, import: &StreamImport) -> Result<Fenced<Bounds>> {
        import.validate(self.options.max_record_bytes)?;
        self.fenced(|state| {
            let id = &import.stream.id;
            if import.after == 0 {
                if let Some(entry) = state.streams.get(id) {
                    let current = match entry {
                        StreamEntry::Active(history) => {
                            StreamAvailability::Active(history.key.clone())
                        }
                        StreamEntry::Unavailable(last) => {
                            StreamAvailability::Unavailable(last.clone())
                        }
                    };
                    return Ok(Fenced::Stale(StaleWrite {
                        index: 0,
                        current: Some(current),
                    }));
                }
                if state
                    .retired
                    .iter()
                    .any(|history| history.key == import.stream)
                {
                    return Ok(Fenced::Stale(StaleWrite {
                        index: 0,
                        current: Some(StreamAvailability::Unavailable(import.stream.clone())),
                    }));
                }
                let metadata_bytes = state.name_charge(id);
                if state.streams.len() >= self.options.max_streams
                    || state
                        .stream_metadata_bytes
                        .checked_add(metadata_bytes)
                        .is_none_or(|bytes| bytes > self.options.max_stream_metadata_bytes)
                {
                    return Err(Error::CapacityExceeded);
                }
            } else {
                match Self::history(state, &import.stream) {
                    Ok(history) if history.tail == import.after => {
                        Self::plain_write_allowed(history)?;
                    }
                    Ok(history) => {
                        return Ok(Fenced::Stale(StaleWrite {
                            index: 0,
                            current: Some(StreamAvailability::Active(history.key.clone())),
                        }))
                    }
                    Err(error) => return StaleWrite::from_error(0, error).map(Fenced::Stale),
                }
            }
            let stored: usize = import
                .events
                .iter()
                .map(|event| event.accounted_bytes() + 256)
                .sum();
            if state.history_records + import.events.len() > self.options.max_history_records
                || state
                    .history_bytes
                    .checked_add(stored)
                    .is_none_or(|total| total > self.options.max_history_bytes)
            {
                return Err(Error::CapacityExceeded);
            }
            // Every check runs before the first change, so a refusal stores nothing.
            let mut nows = Vec::with_capacity(import.events.len());
            let mut charged = 0usize;
            for event in &import.events {
                charged += event.accounted_bytes() + 256;
                nows.push(self.replication_preflight(state, &import.stream, charged)?);
            }
            if import.after == 0 {
                state.streams.insert(
                    id.clone(),
                    StreamEntry::Active(StreamHistory::empty(import.stream.clone())),
                );
                state.stream_metadata_bytes += state.name_charge(id);
                state.admit(id);
            } else if let Some(StreamEntry::Active(history)) = state.streams.get(id) {
                if let Some(event) = import
                    .events
                    .iter()
                    .find(|event| history.event_offsets.contains_key(&event.id))
                {
                    return Err(Error::IdempotencyConflict {
                        event_id: event.id.clone(),
                    });
                }
            }
            let mut offset = import.after;
            for (event, now) in import.events.iter().zip(nows) {
                offset += 1;
                Self::put_record(state, &import.stream, offset, event.clone(), now);
            }
            state.record_change(id);
            Ok(Fenced::Applied(Bounds {
                floor: Cursor::new(import.stream.clone(), 0),
                tail: Cursor::new(import.stream.clone(), offset),
            }))
        })
    }

    async fn remove_stream(&self, stream: &StreamKey) -> Result<Fenced<()>> {
        self.fenced(|state| {
            let current = match state.streams.get(&stream.id) {
                None => {
                    return Ok(Fenced::Stale(StaleWrite {
                        index: 0,
                        current: None,
                    }))
                }
                Some(StreamEntry::Active(history)) => {
                    StreamAvailability::Active(history.key.clone())
                }
                Some(StreamEntry::Unavailable(last)) => {
                    StreamAvailability::Unavailable(last.clone())
                }
            };
            let (StreamAvailability::Active(key) | StreamAvailability::Unavailable(key)) = &current;
            if key != stream {
                return Ok(Fenced::Stale(StaleWrite {
                    index: 0,
                    current: Some(current),
                }));
            }
            #[cfg(feature = "replication")]
            if let Some(replica) = Self::required_replica(state, stream) {
                return Err(Error::ReplicaProtectionActive { replica });
            }
            let retires = matches!(current, StreamAvailability::Active(_));
            let retired_charge = stream.id.as_str().len() + 256;
            if retires
                && (state.retired_lifetimes >= self.options.max_retired_lifetimes
                    || state
                        .retired_metadata_bytes
                        .checked_add(retired_charge)
                        .is_none_or(|total| total > self.options.max_retired_metadata_bytes))
            {
                return Err(Error::CapacityExceeded);
            }
            let prior = state
                .streams
                .remove(&stream.id)
                .expect("checked the name above");
            if let StreamEntry::Active(history) = prior {
                #[cfg(feature = "replication")]
                state.replication_commit_times.remove(&history.key);
                state.retired.push_back(history);
                state.retired_lifetimes += 1;
                state.retired_metadata_bytes += retired_charge;
            }
            // The name's metadata charge stays: the feed keeps the name.
            state.unadmit(&stream.id);
            state.record_change_of(stream.clone(), false, 0);
            Ok(Fenced::Applied(()))
        })
    }
}

#[async_trait]
impl StreamCatalog for MemoryStore {
    async fn streams(&self, prefix: &str, after: u64, limit: usize) -> Result<StreamPage> {
        validate_listing_limit(limit)?;
        let state = self.lock()?;
        if state.closed {
            return Err(Error::Closed);
        }
        let mut streams = Vec::new();
        let mut complete = true;
        for (&position, id) in state.feed.by_position.range(after.saturating_add(1)..) {
            if !id.as_str().starts_with(prefix) {
                continue;
            }
            if streams.len() == limit {
                complete = false;
                break;
            }
            let Some(StreamEntry::Active(history)) = state.streams.get(id) else {
                return Err(Error::StoreCorrupt(
                    "admitted name has no active lifetime".into(),
                ));
            };
            streams.push(StreamListing {
                stream: history.key.clone(),
                position,
            });
        }
        Ok(StreamPage { streams, complete })
    }
}

#[async_trait]
impl ChangeFeed for MemoryStore {
    async fn changes_since(&self, after: Revision, limit: usize) -> Result<ChangePage> {
        validate_listing_limit(limit)?;
        let state = self.lock()?;
        if state.closed {
            return Err(Error::Closed);
        }
        let mut changes = Vec::new();
        let mut complete = true;
        for (_, id) in state.feed.by_revision.range(after.0.saturating_add(1)..) {
            if changes.len() == limit {
                complete = false;
                break;
            }
            changes.push(state.feed.latest[id].clone());
        }
        let through = match (complete, changes.last()) {
            (true, _) => Revision(state.feed.revision.max(after.0)),
            (false, Some(last)) => last.revision,
            (false, None) => after,
        };
        Ok(ChangePage {
            changes,
            through,
            complete,
        })
    }

    fn wake(&self) -> ChangeWake {
        self.waker.subscribe()
    }
}
