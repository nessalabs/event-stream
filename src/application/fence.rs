//! Ports for a store that several processes may open, one writer at a time.
//!
//! The rule is simple. A leader gets an epoch from its lease and opens each
//! store with it. Opening raises the store's one fence to that epoch before the
//! handle can read anything, so the leader always replays after the fence is
//! up. Every write checks the fence inside its own transaction. A handle whose
//! epoch is below the fence is deposed: its writes are refused and nothing it
//! sends is stored.
use super::append_batch::AppendBatch;
use super::types::{Error, Result};
use crate::domain::*;
use async_trait::async_trait;
use std::time::Duration;
use tokio::sync::watch;

/// Most events one import call may carry; larger histories import in chunks.
pub const MAX_IMPORT_EVENTS: usize = 64;
/// Most entries one catalog or change-feed page may return.
pub const MAX_LISTING_PAGE: usize = 1024;

/// The outcome of one fenced write. Only `Applied` stored anything.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Fenced<T> {
    Applied(T),
    /// A precondition named in the request no longer holds. Nothing was stored.
    Stale(StaleWrite),
    /// The store's fence is above this handle's epoch. Nothing was stored, and
    /// nothing this handle sends later will be.
    Deposed {
        fence: FenceEpoch,
    },
}

impl<T> Fenced<T> {
    pub fn applied(self) -> Option<T> {
        match self {
            Self::Applied(value) => Some(value),
            _ => None,
        }
    }
}

/// Which request item went stale, and what the store holds instead.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StaleWrite {
    /// Position in the request (0 for single-stream requests).
    pub index: usize,
    /// The name's current lifetime, or `None` when the name has no lifetime.
    pub current: Option<StreamAvailability>,
}

impl StaleWrite {
    /// Turn a store refusal about one stream's identity into a stale outcome.
    /// Any other error is returned unchanged for the caller to raise.
    pub fn from_error(index: usize, error: Error) -> std::result::Result<Self, Error> {
        match error {
            Error::StaleIncarnation { current } => Ok(Self {
                index,
                current: Some(*current),
            }),
            Error::StreamUnavailable { last } => Ok(Self {
                index,
                current: Some(StreamAvailability::Unavailable(*last)),
            }),
            Error::StreamNotFound => Ok(Self {
                index,
                current: None,
            }),
            other => Err(other),
        }
    }
}

/// Copy part of one stream's history into a store, keeping its identity.
///
/// `after` is the stream's tail before this chunk. With `after = 0` the name
/// must have no lifetime in the destination, and the stream is created with
/// exactly `stream.incarnation`. With `after > 0` the stream must be active
/// with that key and that tail. The events take offsets `after + 1` onward.
///
/// Example: a 130-event stream imports as three chunks with `after` 0, 64
/// and 128. A retried chunk whose precondition no longer holds returns
/// `Stale`; read `bounds` and resume from the tail it reports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamImport {
    pub stream: StreamKey,
    pub after: u64,
    pub events: Vec<NewEvent>,
}

impl StreamImport {
    /// Reject before storage I/O: no events, too many, or repeated identities.
    pub fn validate(&self, max_record_bytes: usize) -> Result<()> {
        if self.events.is_empty() || self.events.len() > MAX_IMPORT_EVENTS {
            return Err(Error::InvalidConfig(format!(
                "an import carries 1 to {MAX_IMPORT_EVENTS} events"
            )));
        }
        if self.after.checked_add(self.events.len() as u64).is_none() {
            return Err(Error::OffsetOverflow);
        }
        let mut seen = std::collections::HashSet::with_capacity(self.events.len());
        for event in &self.events {
            if event.accounted_bytes() > max_record_bytes {
                return Err(Error::PayloadTooLarge);
            }
            if !seen.insert(&event.id) {
                return Err(Error::IdempotencyConflict {
                    event_id: event.id.clone(),
                });
            }
        }
        Ok(())
    }
}

/// Fenced writes. Every method checks the fence inside the same transaction
/// that stores its rows. Every other write of a deposed handle (any port) is
/// refused as well, and stores nothing. Reads on a deposed handle may still
/// succeed or may return `Deposed`; a deposed leader should stop either way.
///
/// The fence tells epochs apart, not handles: two handles opened with the same
/// epoch can both write. The lease must give each epoch to one holder only.
#[async_trait]
pub trait FencedStore: super::LifecycleStore {
    /// The epoch this handle was opened with. Open raised the fence to it.
    fn epoch(&self) -> FenceEpoch;

    /// The store's current fence. It is at least this handle's epoch unless a
    /// newer leader has opened the store since.
    async fn fence(&self) -> Result<FenceEpoch>;

    /// Append every item or none. Exact retries deduplicate as in
    /// `append_atomic`. A stale stream identity returns `Stale` with the
    /// item's index; any other refusal (for example `IdempotencyConflict`)
    /// returns that error. Either way nothing in the batch is stored.
    async fn append_fenced(&self, batch: &AppendBatch) -> Result<Fenced<Vec<AppendReceipt>>>;

    /// Reset or delete under the fence. A stale expected identity returns
    /// `Stale`; receipts and conflicts behave as in `change_lifecycle`.
    async fn lifecycle_fenced(&self, request: LifecycleRequest)
        -> Result<Fenced<LifecycleReceipt>>;

    /// Store one chunk of a stream's history with its identity and offsets.
    async fn import_stream(&self, import: &StreamImport) -> Result<Fenced<Bounds>>;

    /// Forget a stream's name so it can be created or imported again. The
    /// lifetime is retired, and `cleanup_retired` reclaims its records later.
    /// `stream` must be the name's current lifetime, active or deleted.
    async fn remove_stream(&self, stream: &StreamKey) -> Result<Fenced<()>>;
}

/// One active stream and where it sits in admission order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamListing {
    pub stream: StreamKey,
    /// Increases with each lifetime the store creates. A reset lifetime gets
    /// a new, later position.
    pub position: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamPage {
    pub streams: Vec<StreamListing>,
    /// Pass the last listing's position as `after` to read the next page.
    pub complete: bool,
}

/// List active streams by name prefix, oldest lifetime first.
#[async_trait]
pub trait StreamCatalog: super::EventStore {
    /// Active streams whose name starts with `prefix` and whose position is
    /// after `after`, in position order, at most `limit` of them.
    async fn streams(&self, prefix: &str, after: u64, limit: usize) -> Result<StreamPage>;
}

/// The latest change to one stream name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamChange {
    /// The name's latest lifetime (active, deleted or removed).
    pub stream: StreamKey,
    pub active: bool,
    pub tail: u64,
    pub revision: Revision,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangePage {
    /// Each changed name once, at its latest revision, in revision order.
    pub changes: Vec<StreamChange>,
    /// Read the next page after this revision. When `complete`, every change
    /// committed up to `through` is in this page or an earlier one.
    pub through: Revision,
    pub complete: bool,
}

/// Wake-then-read. A wake carries no data: it says "something may have
/// changed, read again". Wakes may be lost or repeated, so readers also poll.
#[async_trait]
pub trait ChangeFeed: super::EventStore {
    /// Names changed after `after`, read in one consistent snapshot.
    async fn changes_since(&self, after: Revision, limit: usize) -> Result<ChangePage>;
    /// A wake for changes committed through this handle. Changes made by
    /// other processes wake it only through the deployment's own notifier.
    fn wake(&self) -> ChangeWake;
}

/// A lossy hint that the store may have changed.
#[derive(Clone, Debug)]
pub struct ChangeWake(watch::Receiver<()>);

impl ChangeWake {
    /// Resolve when a change may have committed, or after `poll`, whichever is
    /// first. Returns `false` on the poll timer. Both mean "read again".
    pub async fn wait(&mut self, poll: Duration) -> bool {
        matches!(
            tokio::time::timeout(poll, self.0.changed()).await,
            Ok(Ok(()))
        )
    }
}

/// The sending side kept by an adapter. Sending never blocks or fails.
#[derive(Debug)]
pub struct ChangeWaker(watch::Sender<()>);

impl Default for ChangeWaker {
    fn default() -> Self {
        Self(watch::channel(()).0)
    }
}

impl ChangeWaker {
    pub fn wake(&self) {
        self.0.send_replace(());
    }
    pub fn subscribe(&self) -> ChangeWake {
        ChangeWake(self.0.subscribe())
    }
}

/// Validate a catalog or feed page size before storage I/O.
pub fn validate_listing_limit(limit: usize) -> Result<()> {
    if limit == 0 || limit > MAX_LISTING_PAGE {
        return Err(Error::InvalidConfig(format!(
            "a listing page holds 1 to {MAX_LISTING_PAGE} entries"
        )));
    }
    Ok(())
}
