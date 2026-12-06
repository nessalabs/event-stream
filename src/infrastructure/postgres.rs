//! A Postgres store that several processes can open, one writer at a time.
//!
//! The adapter does not open connections itself. The caller supplies them
//! through `PostgresConnections`, so the deployment decides pooling, TLS and
//! credentials. All of one store's tables live in one Postgres schema that the
//! caller names (one store per organization, for example).
//!
//! Every write starts by updating the store's single row in `es_store`:
//!
//! ```text
//! UPDATE es_store SET revision = revision + k WHERE fence <= my_epoch RETURNING revision
//! ```
//!
//! That one statement does three jobs. It checks the fence inside the write's
//! own transaction. It takes the row lock, so writes to one store commit one
//! at a time and a fence raise waits for in-flight writes to finish. And it
//! hands out revisions in commit order, so a change-feed reader never skips a
//! change that commits late. Reads take no lock.
use crate::application::*;
use crate::domain::*;
use async_trait::async_trait;
use std::{
    ops::DerefMut,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio_postgres::{error::SqlState, Client, GenericClient, Row, Transaction};

pub const POSTGRES_FORMAT_VERSION: i32 = 1;

/// One connection lent to the store for one operation.
pub type PostgresConnection = Box<dyn DerefMut<Target = Client> + Send>;

/// The caller's connection source: a pool, a single client, or a test helper.
#[async_trait]
pub trait PostgresConnections: Send + Sync + 'static {
    async fn connection(&self) -> Result<PostgresConnection>;
}

#[derive(Clone)]
pub struct PostgresOptions {
    pub connections: Arc<dyn PostgresConnections>,
    /// The Postgres schema holding this store's tables: lowercase ASCII
    /// letters, digits and `_`, starting with a letter or `_`.
    pub schema: String,
    /// The epoch this handle writes under. Open raises the fence to it.
    pub fence: FenceEpoch,
    pub max_record_bytes: usize,
    pub max_concurrent_reads: usize,
    /// When set, every committed write runs `pg_notify(channel, '')` in its
    /// transaction. The payload is empty: listeners read the change feed.
    pub notify_channel: Option<String>,
    /// How long a write or an open waits for the store row before it gives
    /// up with `Overloaded`. Without it, a new leader's open could wait
    /// behind a frozen old leader's transaction until the server noticed.
    pub lock_timeout: std::time::Duration,
    /// How long a write transaction may sit idle before Postgres ends it.
    /// This frees the store row from a leader that froze mid-write, so the
    /// next leader's open goes through.
    pub idle_in_transaction_timeout: std::time::Duration,
}

impl std::fmt::Debug for PostgresOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresOptions")
            .field("schema", &self.schema)
            .field("fence", &self.fence)
            .field("max_record_bytes", &self.max_record_bytes)
            .field("notify_channel", &self.notify_channel)
            .field("lock_timeout", &self.lock_timeout)
            .finish_non_exhaustive()
    }
}

impl PostgresOptions {
    pub fn new(connections: Arc<dyn PostgresConnections>, schema: impl Into<String>) -> Self {
        Self {
            connections,
            schema: schema.into(),
            fence: FenceEpoch::UNFENCED,
            max_record_bytes: 1024 * 1024,
            max_concurrent_reads: 64,
            notify_channel: None,
            lock_timeout: std::time::Duration::from_secs(5),
            idle_in_transaction_timeout: std::time::Duration::from_secs(10),
        }
    }

    fn validate(&self) -> Result<()> {
        if !identifier(&self.schema) {
            return Err(Error::InvalidConfig("invalid Postgres schema name".into()));
        }
        if self
            .notify_channel
            .as_deref()
            .is_some_and(|channel| !identifier(channel))
        {
            return Err(Error::InvalidConfig("invalid notify channel name".into()));
        }
        let millis = |d: std::time::Duration| d.as_millis();
        if !(1..=i32::MAX as u128).contains(&millis(self.lock_timeout))
            || !(1..=i32::MAX as u128).contains(&millis(self.idle_in_transaction_timeout))
        {
            return Err(Error::InvalidConfig(
                "Postgres timeouts must be between 1 ms and i32::MAX ms".into(),
            ));
        }
        if self.max_record_bytes == 0 || self.max_concurrent_reads == 0 {
            return Err(Error::InvalidConfig(
                "Postgres limits must be nonzero".into(),
            ));
        }
        if i64::try_from(self.fence.0).is_err() {
            return Err(Error::InvalidConfig("fence epoch is too large".into()));
        }
        Ok(())
    }
}

pub struct PostgresStore {
    options: PostgresOptions,
    sql: Sql,
    closed: AtomicBool,
    waker: ChangeWaker,
}

/// Statements with the schema name filled in once.
struct Sql {
    lock: String,
    fence: String,
    name: String,
    insert_record: String,
    lookup: String,
    read: String,
    set_name: String,
    retire: String,
    insert_lifetime: String,
    receipt: String,
    insert_receipt: String,
    oldest_retired: String,
    retired_records: String,
    delete_records: String,
    lifetime_has_records: String,
    delete_lifetime: String,
    any_retired: String,
    lifetime_held: String,
    streams: String,
    changes: String,
    revision: String,
}

impl Sql {
    fn new(s: &str) -> Self {
        Self {
            lock: format!(
                "UPDATE {s}.es_store SET revision=revision+$2 WHERE singleton AND fence<=$1 RETURNING revision"
            ),
            fence: format!("SELECT fence FROM {s}.es_store WHERE singleton"),
            name: format!(
                "SELECT incarnation,active_lifetime,removed,tail FROM {s}.es_names WHERE public_id=$1"
            ),
            insert_record: format!(
                "INSERT INTO {s}.es_records(lifetime,\"offset\",event_id,schema_id,schema_version,payload) VALUES($1,$2,$3,$4,$5,$6)"
            ),
            lookup: format!(
                "SELECT \"offset\",schema_id,schema_version,payload FROM {s}.es_records WHERE lifetime=$1 AND event_id=$2"
            ),
            read: format!(
                // Only a byte-bounded prefix of the page leaves the server: the
                // running size (as `NewEvent::accounted_bytes` counts it) is
                // worked out before any payload is sent. The first record always
                // comes, so an oversized one is reported, not skipped.
                "SELECT r.\"offset\",r.event_id,r.schema_id,r.schema_version,r.payload
                 FROM (SELECT \"offset\",sum(octet_length(payload)+octet_length(event_id)
                                            +octet_length(schema_id)+128)
                              OVER (ORDER BY \"offset\") AS running
                       FROM (SELECT \"offset\",payload,event_id,schema_id FROM {s}.es_records
                             WHERE lifetime=$1 AND \"offset\">$2 AND \"offset\"<=$3
                             ORDER BY \"offset\" LIMIT $4) limited) sized
                 JOIN {s}.es_records r ON r.lifetime=$1 AND r.\"offset\"=sized.\"offset\"
                 WHERE sized.running<=$5 OR sized.\"offset\"=$2+1
                 ORDER BY r.\"offset\""
            ),
            set_name: format!(
                "INSERT INTO {s}.es_names(public_id,incarnation,active_lifetime,removed,position,revision,tail)
                 VALUES($1,$2,$3,$4,$5,$6,$7)
                 ON CONFLICT(public_id) DO UPDATE SET incarnation=excluded.incarnation,
                   active_lifetime=excluded.active_lifetime,removed=excluded.removed,
                   position=excluded.position,revision=excluded.revision,tail=excluded.tail"
            ),
            retire: format!(
                "UPDATE {s}.es_lifetimes SET retired_order=$2 WHERE lifetime=$1 AND retired_order IS NULL"
            ),
            insert_lifetime: format!(
                "INSERT INTO {s}.es_lifetimes(lifetime,public_id,incarnation) VALUES($1,$2,$3)"
            ),
            receipt: format!(
                "SELECT action,public_id,incarnation,replacement FROM {s}.es_lifecycle_receipts WHERE operation_id=$1"
            ),
            insert_receipt: format!(
                "INSERT INTO {s}.es_lifecycle_receipts(operation_id,action,public_id,incarnation,replacement) VALUES($1,$2,$3,$4,$5)"
            ),
            oldest_retired: format!(
                "SELECT lifetime,public_id,incarnation FROM {s}.es_lifetimes WHERE retired_order IS NOT NULL ORDER BY retired_order LIMIT 1"
            ),
            retired_records: format!(
                "SELECT \"offset\",octet_length(event_id)+octet_length(schema_id)+octet_length(payload)
                 FROM {s}.es_records WHERE lifetime=$1 ORDER BY \"offset\" LIMIT $2"
            ),
            delete_records: format!(
                "DELETE FROM {s}.es_records WHERE lifetime=$1 AND \"offset\"<=$2"
            ),
            lifetime_has_records: format!(
                "SELECT EXISTS(SELECT 1 FROM {s}.es_records WHERE lifetime=$1)"
            ),
            delete_lifetime: format!("DELETE FROM {s}.es_lifetimes WHERE lifetime=$1"),
            any_retired: format!(
                "SELECT EXISTS(SELECT 1 FROM {s}.es_lifetimes WHERE retired_order IS NOT NULL)"
            ),
            lifetime_held: format!(
                "SELECT EXISTS(SELECT 1 FROM {s}.es_lifetimes WHERE public_id=$1 AND incarnation=$2)"
            ),
            streams: format!(
                "SELECT public_id,incarnation,position FROM {s}.es_names
                 WHERE active_lifetime IS NOT NULL AND public_id>=$1 AND ($2::text IS NULL OR public_id<$2)
                   AND position>$3
                 ORDER BY position LIMIT $4"
            ),
            changes: format!(
                "SELECT public_id,incarnation,active_lifetime IS NOT NULL,tail,revision FROM {s}.es_names
                 WHERE revision>$1 ORDER BY revision LIMIT $2"
            ),
            revision: format!("SELECT revision FROM {s}.es_store WHERE singleton"),
        }
    }
}

/// A name this adapter will put in SQL: lowercase ASCII letters, digits and
/// `_`, not starting with a digit, at most 63 bytes.
fn identifier(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_lowercase() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

/// The schema name as a quoted identifier, so a name that is also an SQL
/// keyword (`user`, say) still works. Validation allows only lowercase ASCII
/// letters, digits and `_`, so the quotes never need escaping.
fn quoted(schema: &str) -> String {
    format!("\"{schema}\"")
}

/// The store's tables, in a schema that already exists.
fn tables_sql(s: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {s}.es_store(
           singleton boolean PRIMARY KEY CHECK(singleton),
           format_version integer NOT NULL,
           fence bigint NOT NULL CHECK(fence>=0),
           revision bigint NOT NULL CHECK(revision>=0));
         CREATE TABLE IF NOT EXISTS {s}.es_lifetimes(
           lifetime bigint PRIMARY KEY,
           public_id text COLLATE \"C\" NOT NULL,
           incarnation bytea NOT NULL CHECK(length(incarnation)=16),
           retired_order bigint,
           UNIQUE(public_id,incarnation));
         CREATE INDEX IF NOT EXISTS es_lifetimes_retired ON {s}.es_lifetimes(retired_order)
           WHERE retired_order IS NOT NULL;
         CREATE TABLE IF NOT EXISTS {s}.es_names(
           public_id text COLLATE \"C\" PRIMARY KEY,
           incarnation bytea NOT NULL CHECK(length(incarnation)=16),
           active_lifetime bigint REFERENCES {s}.es_lifetimes(lifetime),
           removed boolean NOT NULL,
           position bigint NOT NULL,
           revision bigint NOT NULL,
           tail bigint NOT NULL CHECK(tail>=0));
         CREATE INDEX IF NOT EXISTS es_names_revision ON {s}.es_names(revision);
         CREATE INDEX IF NOT EXISTS es_names_position ON {s}.es_names(position)
           WHERE active_lifetime IS NOT NULL;
         CREATE TABLE IF NOT EXISTS {s}.es_records(
           lifetime bigint NOT NULL REFERENCES {s}.es_lifetimes(lifetime),
           \"offset\" bigint NOT NULL CHECK(\"offset\">0),
           event_id text NOT NULL,
           schema_id text NOT NULL,
           schema_version bigint NOT NULL,
           payload bytea NOT NULL,
           PRIMARY KEY(lifetime,\"offset\"),
           UNIQUE(lifetime,event_id));
         CREATE TABLE IF NOT EXISTS {s}.es_lifecycle_receipts(
           operation_id text PRIMARY KEY,
           action smallint NOT NULL CHECK(action IN (0,1)),
           public_id text NOT NULL,
           incarnation bytea NOT NULL,
           replacement bytea);
         INSERT INTO {s}.es_store(singleton,format_version,fence,revision)
           VALUES(true,{POSTGRES_FORMAT_VERSION},0,0) ON CONFLICT DO NOTHING;"
    )
}

/// Makes the store's tables, and its schema only when the schema is missing.
/// `CREATE SCHEMA IF NOT EXISTS` checks the right to create schemas before it
/// looks for the schema, so a role that owns its schema but may not create
/// one would be refused by a statement that had nothing to do.
async fn create_in<C: GenericClient + Sync>(client: &C, schema: &str) -> Result<()> {
    let name = quoted(schema);
    let missing: bool = client
        .query_one(
            "SELECT NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname=$1)",
            &[&schema],
        )
        .await
        .map_err(|e| sql_error("look up schema", e))?
        .get(0);
    if missing {
        client
            .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {name}"))
            .await
            .map_err(|e| sql_error("create schema", e))?;
    }
    client
        .batch_execute(&tables_sql(&name))
        .await
        .map_err(|e| sql_error("create store tables", e))
}

fn sql_error(action: &str, error: tokio_postgres::Error) -> Error {
    if error.code() == Some(&SqlState::DISK_FULL) {
        return Error::CapacityExceeded;
    }
    if error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) {
        // Another transaction held the store row past `lock_timeout`.
        return Error::Overloaded;
    }
    match error.as_db_error() {
        Some(db) => {
            Error::StoreWriteFailed(format!("{action}: {}: {}", db.code().code(), db.message()))
        }
        None => Error::StoreWriteFailed(format!("{action}: {error}")),
    }
}

fn as_i64(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::OffsetOverflow)
}

fn as_u64(value: i64, what: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| Error::StoreCorrupt(format!("{what} is negative")))
}

fn incarnation(bytes: &[u8]) -> Result<IncarnationId> {
    Ok(IncarnationId(bytes.try_into().map_err(|_| {
        Error::StoreCorrupt("incarnation is not 16 bytes".into())
    })?))
}

/// What a name holds right now.
struct NameRow {
    key: StreamKey,
    active: Option<i64>,
    tail: u64,
}

impl NameRow {
    fn availability(&self) -> StreamAvailability {
        match self.active {
            Some(_) => StreamAvailability::Active(self.key.clone()),
            None => StreamAvailability::Unavailable(self.key.clone()),
        }
    }
}

/// One name's row as a write stores it in `es_names`.
struct NameWrite {
    active: Option<i64>,
    removed: bool,
    position: i64,
    revision: i64,
    tail: u64,
}

impl PostgresStore {
    /// Replace the store in `schema` with an empty one whose fence is already
    /// at `fence`, inside the caller's transaction.
    ///
    /// A fence lives in the store, so a store that does not exist has no
    /// fence: whoever opens it first sets it, at any epoch. An operator that
    /// wipes a deployment must therefore never leave the store missing. This
    /// drops every table in the schema (the store owns it), makes the store's
    /// tables again and sets the fence. The schema itself stays, with its
    /// owner, so a role that owns the schema but may not create one can run
    /// this. A handle from before the wipe is refused as soon as the caller's
    /// transaction commits. Nothing changes if that transaction rolls back.
    pub async fn recreate_in(
        transaction: &tokio_postgres::Transaction<'_>,
        schema: &str,
        fence: FenceEpoch,
    ) -> Result<()> {
        if !identifier(schema) {
            return Err(Error::InvalidConfig("invalid Postgres schema name".into()));
        }
        let epoch = as_i64(fence.0)?;
        let name = quoted(schema);
        transaction
            .execute("SELECT pg_advisory_xact_lock(hashtext($1))", &[&schema])
            .await
            .map_err(|e| sql_error("lock schema creation", e))?;
        let tables = transaction
            .query(
                "SELECT tablename::text FROM pg_tables WHERE schemaname=$1 ORDER BY tablename",
                &[&schema],
            )
            .await
            .map_err(|e| sql_error("list store tables", e))?;
        for table in tables {
            let table: String = table.get(0);
            let table = table.replace('"', "\"\"");
            transaction
                .batch_execute(&format!("DROP TABLE {name}.\"{table}\" CASCADE"))
                .await
                .map_err(|e| sql_error("drop store table", e))?;
        }
        create_in(transaction, schema).await?;
        transaction
            .execute(
                &format!("UPDATE {name}.es_store SET fence=$1 WHERE singleton"),
                &[&epoch],
            )
            .await
            .map_err(|e| sql_error("seed fence", e))?;
        Ok(())
    }

    async fn connection(&self) -> Result<PostgresConnection> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        self.options.connections.connection().await
    }

    async fn name<C: GenericClient + Sync>(
        &self,
        client: &C,
        id: &StreamId,
    ) -> Result<Option<NameRow>> {
        let row = client
            .query_opt(&self.sql.name, &[&id.as_str()])
            .await
            .map_err(|e| sql_error("read stream name", e))?;
        let Some(row) = row else { return Ok(None) };
        if row.get::<_, bool>(2) {
            return Ok(None);
        }
        Ok(Some(NameRow {
            key: StreamKey {
                id: id.clone(),
                incarnation: incarnation(row.get(0))?,
            },
            active: row.get(1),
            tail: as_u64(row.get(3), "tail")?,
        }))
    }

    /// Resolve a key to its active lifetime and tail, or the refusal the
    /// shared contract names.
    async fn active<C: GenericClient + Sync>(
        &self,
        client: &C,
        stream: &StreamKey,
    ) -> Result<(i64, u64)> {
        let name = self
            .name(client, &stream.id)
            .await?
            .ok_or(Error::StreamNotFound)?;
        match name.active {
            None => Err(Error::StreamUnavailable {
                last: Box::new(name.key),
            }),
            Some(_) if name.key != *stream => Err(Error::StaleIncarnation {
                current: Box::new(StreamAvailability::Active(name.key)),
            }),
            Some(lifetime) => Ok((lifetime, name.tail)),
        }
    }

    /// Take the store row for a write and `bump` revisions. `Err(Deposed)`
    /// when the fence is above this handle's epoch.
    async fn lock(&self, tx: &Transaction<'_>, bump: usize) -> Result<i64> {
        let epoch = as_i64(self.options.fence.0)?;
        let bump = i64::try_from(bump).map_err(|_| Error::CapacityExceeded)?;
        match tx
            .query_opt(&self.sql.lock, &[&epoch, &bump])
            .await
            .map_err(|e| sql_error("take store row", e))?
        {
            Some(row) => Ok(row.get(0)),
            None => Err(Error::Deposed {
                fence: self.read_fence(tx).await?,
            }),
        }
    }

    async fn read_fence<C: GenericClient + Sync>(&self, client: &C) -> Result<FenceEpoch> {
        let row = client
            .query_one(&self.sql.fence, &[])
            .await
            .map_err(|e| sql_error("read fence", e))?;
        Ok(FenceEpoch(as_u64(row.get(0), "fence")?))
    }

    async fn notify(&self, tx: &Transaction<'_>) -> Result<()> {
        if let Some(channel) = &self.options.notify_channel {
            tx.execute("SELECT pg_notify($1,'')", &[channel])
                .await
                .map_err(|e| sql_error("notify change", e))?;
        }
        Ok(())
    }

    async fn set_name(&self, tx: &Transaction<'_>, key: &StreamKey, row: NameWrite) -> Result<()> {
        tx.execute(
            &self.sql.set_name,
            &[
                &key.id.as_str(),
                &key.incarnation.0.as_slice(),
                &row.active,
                &row.removed,
                &row.position,
                &row.revision,
                &as_i64(row.tail)?,
            ],
        )
        .await
        .map_err(|e| sql_error("write stream name", e))?;
        Ok(())
    }

    async fn position<C: GenericClient + Sync>(&self, client: &C, id: &StreamId) -> Result<i64> {
        let row = client
            .query_one(
                &format!(
                    "SELECT position FROM {}.es_names WHERE public_id=$1",
                    quoted(&self.options.schema)
                ),
                &[&id.as_str()],
            )
            .await
            .map_err(|e| sql_error("read stream position", e))?;
        Ok(row.get(0))
    }

    async fn lookup_in<C: GenericClient + Sync>(
        &self,
        client: &C,
        stream: &StreamKey,
        lifetime: i64,
        id: &EventId,
    ) -> Result<Option<Arc<Record>>> {
        let Some(row) = client
            .query_opt(&self.sql.lookup, &[&lifetime, &id.as_str()])
            .await
            .map_err(|e| sql_error("look up event", e))?
        else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Record {
            cursor: Cursor::new(stream.clone(), as_u64(row.get(0), "offset")?),
            event: NewEvent {
                id: id.clone(),
                schema: SchemaRef {
                    id: SchemaId::new(row.get::<_, &str>(1))
                        .map_err(|_| Error::StoreCorrupt("stored schema is invalid".into()))?,
                    version: u32::try_from(row.get::<_, i64>(2)).map_err(|_| {
                        Error::StoreCorrupt("stored schema version is invalid".into())
                    })?,
                },
                payload: Payload::copy_from_slice(row.get(3)),
            },
        })))
    }

    /// Stage one append inside a locked transaction.
    async fn stage(
        &self,
        tx: &Transaction<'_>,
        stream: &StreamKey,
        lifetime: i64,
        tail: u64,
        event: &NewEvent,
    ) -> Result<AppendReceipt> {
        if let Some(existing) = self.lookup_in(tx, stream, lifetime, &event.id).await? {
            return if existing.event == *event {
                Ok(AppendReceipt {
                    record: existing,
                    kind: AppendKind::Deduplicated,
                })
            } else {
                Err(Error::IdempotencyConflict {
                    event_id: event.id.clone(),
                })
            };
        }
        let offset = tail.checked_add(1).ok_or(Error::OffsetOverflow)?;
        tx.execute(
            &self.sql.insert_record,
            &[
                &lifetime,
                &as_i64(offset)?,
                &event.id.as_str(),
                &event.schema.id.as_str(),
                &i64::from(event.schema.version),
                &event.payload.as_bytes(),
            ],
        )
        .await
        .map_err(|e| sql_error("insert event", e))?;
        Ok(AppendReceipt {
            record: Arc::new(Record {
                cursor: Cursor::new(stream.clone(), offset),
                event: event.clone(),
            }),
            kind: AppendKind::Inserted,
        })
    }

    async fn set_tail(
        &self,
        tx: &Transaction<'_>,
        id: &StreamId,
        tail: u64,
        revision: i64,
    ) -> Result<()> {
        tx.execute(
            &format!(
                "UPDATE {}.es_names SET tail=$2,revision=$3 WHERE public_id=$1",
                quoted(&self.options.schema)
            ),
            &[&id.as_str(), &as_i64(tail)?, &revision],
        )
        .await
        .map_err(|e| sql_error("advance tail", e))?;
        Ok(())
    }

    /// Commit, then wake local readers. A lost commit reply becomes `unknown`
    /// so the caller reconciles by identity.
    async fn commit(&self, tx: Transaction<'_>, unknown: impl FnOnce() -> Error) -> Result<()> {
        self.notify(&tx).await?;
        tx.commit().await.map_err(|_| unknown())?;
        self.waker.wake();
        Ok(())
    }

    /// A read-only transaction with one snapshot. Every read of more than one
    /// statement runs in one, so a write committing between its statements
    /// (a reset and cleanup, say) can never look like a missing record.
    async fn snapshot<'a>(&self, client: &'a mut Client) -> Result<Transaction<'a>> {
        client
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await
            .map_err(|e| sql_error("begin snapshot read", e))
    }

    /// Start a write transaction with the store's time limits. Every write
    /// and every open start here, so none can wait on the store row forever
    /// or hold it forever.
    async fn begin<'a>(&self, client: &'a mut Client) -> Result<Transaction<'a>> {
        let tx = client
            .transaction()
            .await
            .map_err(|e| sql_error("begin transaction", e))?;
        tx.batch_execute(&format!(
            "SET LOCAL lock_timeout = {}; SET LOCAL idle_in_transaction_session_timeout = {}",
            self.options.lock_timeout.as_millis(),
            self.options.idle_in_transaction_timeout.as_millis()
        ))
        .await
        .map_err(|e| sql_error("set transaction limits", e))?;
        Ok(tx)
    }

    /// Append every item or none, under the fence.
    async fn append_items(
        &self,
        items: &[(&StreamKey, &NewEvent)],
    ) -> Result<Fenced<Vec<AppendReceipt>>> {
        for (_, event) in items {
            if event.accounted_bytes() > self.options.max_record_bytes {
                return Err(Error::PayloadTooLarge);
            }
        }
        let mut names: Vec<&StreamId> = Vec::new();
        for (stream, _) in items {
            if !names.contains(&&stream.id) {
                names.push(&stream.id);
            }
        }
        let mut client = self.connection().await?;
        let tx = self.begin(&mut client).await?;
        let last_revision = match self.lock(&tx, names.len()).await {
            Ok(revision) => revision,
            Err(Error::Deposed { fence }) => return Ok(Fenced::Deposed { fence }),
            Err(error) => return Err(error),
        };
        let mut tails: std::collections::HashMap<&StreamId, u64> = Default::default();
        let mut receipts = Vec::with_capacity(items.len());
        let mut first_inserted = None;
        for (index, (stream, event)) in items.iter().enumerate() {
            let (lifetime, stored_tail) = match self.active(&tx, stream).await {
                Ok(found) => found,
                Err(error) => return StaleWrite::from_error(index, error).map(Fenced::Stale),
            };
            let tail = tails.get(&stream.id).copied().unwrap_or(stored_tail);
            let receipt = self.stage(&tx, stream, lifetime, tail, event).await?;
            if receipt.kind == AppendKind::Inserted {
                tails.insert(&stream.id, receipt.record.cursor.offset);
                first_inserted.get_or_insert_with(|| event.id.clone());
            }
            receipts.push(receipt);
        }
        let Some(first_inserted) = first_inserted else {
            // Exact retries only: nothing to store, so take no revision.
            let _ = tx.rollback().await;
            return Ok(Fenced::Applied(receipts));
        };
        let first_revision = last_revision - names.len() as i64 + 1;
        for (offset, id) in names.iter().enumerate() {
            if let Some(&tail) = tails.get(id) {
                self.set_tail(&tx, id, tail, first_revision + offset as i64)
                    .await?;
            }
        }
        self.commit(tx, || Error::CommitUnknown {
            event_id: first_inserted,
        })
        .await?;
        Ok(Fenced::Applied(receipts))
    }

    async fn append_each(&self, batch: &AppendBatch) -> Vec<Result<AppendReceipt>> {
        let mut results = Vec::with_capacity(batch.items().len());
        for item in batch.items() {
            results.push(self.append_atomic(&item.stream, item.event.clone()).await);
        }
        results
    }

    async fn create(&self, id: &StreamId, incarnation: IncarnationId) -> Result<Fenced<StreamKey>> {
        let mut client = self.connection().await?;
        let tx = self.begin(&mut client).await?;
        let revision = match self.lock(&tx, 1).await {
            Ok(revision) => revision,
            Err(Error::Deposed { fence }) => return Ok(Fenced::Deposed { fence }),
            Err(error) => return Err(error),
        };
        if let Some(name) = self.name(&tx, id).await? {
            let _ = tx.rollback().await;
            return Ok(Fenced::Stale(StaleWrite {
                index: 0,
                current: Some(name.availability()),
            }));
        }
        let key = StreamKey {
            id: id.clone(),
            incarnation,
        };
        if tx
            .query_one(
                &self.sql.lifetime_held,
                &[&id.as_str(), &incarnation.0.as_slice()],
            )
            .await
            .map_err(|e| sql_error("check retired identity", e))?
            .get::<_, bool>(0)
        {
            let _ = tx.rollback().await;
            return Ok(Fenced::Stale(StaleWrite {
                index: 0,
                current: Some(StreamAvailability::Unavailable(key)),
            }));
        }
        tx.execute(
            &self.sql.insert_lifetime,
            &[&revision, &id.as_str(), &incarnation.0.as_slice()],
        )
        .await
        .map_err(|e| sql_error("create lifetime", e))?;
        self.set_name(
            &tx,
            &key,
            NameWrite {
                active: Some(revision),
                removed: false,
                position: revision,
                revision,
                tail: 0,
            },
        )
        .await?;
        self.commit(tx, || {
            Error::StoreWriteFailed("stream creation commit outcome unknown".into())
        })
        .await?;
        Ok(Fenced::Applied(key))
    }

    async fn lifecycle(&self, request: LifecycleRequest) -> Result<LifecycleReceipt> {
        request.receipt_charge().ok_or(Error::CapacityExceeded)?;
        let mut client = self.connection().await?;
        let tx = self.begin(&mut client).await?;
        let revision = self.lock(&tx, 1).await?;
        if let Some(row) = tx
            .query_opt(&self.sql.receipt, &[&request.operation_id.as_str()])
            .await
            .map_err(|e| sql_error("read lifecycle receipt", e))?
        {
            let _ = tx.rollback().await;
            let stored = receipt_from_row(&request, &row)?;
            return if stored.request == request {
                Ok(stored)
            } else {
                Err(Error::LifecycleConflict {
                    operation_id: request.operation_id,
                })
            };
        }
        let name = self
            .name(&tx, &request.expected.id)
            .await?
            .ok_or(Error::StreamNotFound)?;
        if name.key != request.expected {
            return Err(Error::StaleIncarnation {
                current: Box::new(name.availability()),
            });
        }
        if let Some(active) = name.active {
            tx.execute(&self.sql.retire, &[&active, &revision])
                .await
                .map_err(|e| sql_error("retire lifetime", e))?;
        }
        let replacement = match request.action {
            LifecycleAction::Delete => {
                let position = self.position(&tx, &name.key.id).await?;
                self.set_name(
                    &tx,
                    &name.key,
                    NameWrite {
                        active: None,
                        removed: false,
                        position,
                        revision,
                        tail: 0,
                    },
                )
                .await?;
                None
            }
            LifecycleAction::Reset => {
                let key = StreamKey {
                    id: request.expected.id.clone(),
                    incarnation: super::new_incarnation(),
                };
                tx.execute(
                    &self.sql.insert_lifetime,
                    &[&revision, &key.id.as_str(), &key.incarnation.0.as_slice()],
                )
                .await
                .map_err(|e| sql_error("create replacement lifetime", e))?;
                self.set_name(
                    &tx,
                    &key,
                    NameWrite {
                        active: Some(revision),
                        removed: false,
                        position: revision,
                        revision,
                        tail: 0,
                    },
                )
                .await?;
                Some(key)
            }
        };
        let action: i16 = match request.action {
            LifecycleAction::Delete => 0,
            LifecycleAction::Reset => 1,
        };
        tx.execute(
            &self.sql.insert_receipt,
            &[
                &request.operation_id.as_str(),
                &action,
                &request.expected.id.as_str(),
                &request.expected.incarnation.0.as_slice(),
                &replacement.as_ref().map(|key| key.incarnation.0.to_vec()),
            ],
        )
        .await
        .map_err(|e| sql_error("store lifecycle receipt", e))?;
        let operation_id = request.operation_id.clone();
        self.commit(tx, || Error::LifecycleCommitUnknown { operation_id })
            .await?;
        Ok(LifecycleReceipt {
            request,
            replacement,
        })
    }
}

fn receipt_from_row(request: &LifecycleRequest, row: &Row) -> Result<LifecycleReceipt> {
    let action = match row.get::<_, i16>(0) {
        0 => LifecycleAction::Delete,
        1 => LifecycleAction::Reset,
        _ => {
            return Err(Error::StoreCorrupt(
                "lifecycle receipt action is invalid".into(),
            ))
        }
    };
    let expected = StreamKey {
        id: StreamId::new(row.get::<_, &str>(1))
            .map_err(|_| Error::StoreCorrupt("lifecycle receipt name is invalid".into()))?,
        incarnation: incarnation(row.get(2))?,
    };
    let replacement = row
        .get::<_, Option<&[u8]>>(3)
        .map(incarnation)
        .transpose()?
        .map(|incarnation| StreamKey {
            id: expected.id.clone(),
            incarnation,
        });
    Ok(LifecycleReceipt {
        request: LifecycleRequest {
            operation_id: request.operation_id.clone(),
            expected,
            action,
        },
        replacement,
    })
}

#[async_trait]
impl EventStore for PostgresStore {
    type Options = PostgresOptions;

    async fn open(options: Self::Options) -> Result<Self> {
        options.validate()?;
        let store = Self {
            sql: Sql::new(&quoted(&options.schema)),
            options,
            closed: AtomicBool::new(false),
            waker: ChangeWaker::default(),
        };
        let mut client = store.connection().await?;
        let tx = store.begin(&mut client).await?;
        tx.execute(
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            &[&store.options.schema],
        )
        .await
        .map_err(|e| sql_error("lock schema creation", e))?;
        // Only a missing store runs DDL. `CREATE INDEX IF NOT EXISTS` still
        // locks its table, and a writer holding the store row would deadlock
        // with it, so an existing store goes straight to the fence raise.
        let exists: bool = tx
            .query_one(
                "SELECT to_regclass($1) IS NOT NULL",
                &[&format!("{}.es_store", quoted(&store.options.schema))],
            )
            .await
            .map_err(|e| sql_error("look up store", e))?
            .get(0);
        if !exists {
            create_in(&tx, &store.options.schema).await?;
        }
        let version: i32 = tx
            .query_one(
                &format!(
                    "SELECT format_version FROM {}.es_store WHERE singleton",
                    quoted(&store.options.schema)
                ),
                &[],
            )
            .await
            .map_err(|e| sql_error("read format version", e))?
            .get(0);
        if version != POSTGRES_FORMAT_VERSION {
            return Err(Error::UnsupportedFormat(version as u32));
        }
        // Raise the fence before this handle reads anything. The update takes
        // the store row, so it waits for an older leader's in-flight write.
        let epoch = as_i64(store.options.fence.0)?;
        let raised = tx
            .query_opt(
                &format!(
                    "UPDATE {}.es_store SET fence=$1 WHERE singleton AND fence<=$1 RETURNING fence",
                    quoted(&store.options.schema)
                ),
                &[&epoch],
            )
            .await
            .map_err(|e| sql_error("raise fence", e))?;
        if raised.is_none() {
            let fence = store.read_fence(&tx).await?;
            return Err(Error::Deposed { fence });
        }
        tx.commit()
            .await
            .map_err(|e| sql_error("commit fence raise", e))?;
        drop(client);
        Ok(store)
    }

    fn capabilities(&self) -> StoreCapabilities {
        StoreCapabilities {
            persistence: PersistenceProfile::PowerLoss,
            format_version: POSTGRES_FORMAT_VERSION as u32,
            max_record_bytes: self.options.max_record_bytes,
            max_concurrent_reads: self.options.max_concurrent_reads,
            max_concurrent_writes: 1,
            ownership: "shared database; one writer per fence epoch",
        }
    }

    async fn create_if_absent(&self, id: &StreamId) -> Result<StreamKey> {
        // Most calls find the name: read it without taking the write lock.
        {
            let client = self.connection().await?;
            if let Some(name) = self.name(&**client, id).await? {
                return match name.active {
                    Some(_) => Ok(name.key),
                    None => Err(Error::StreamUnavailable {
                        last: Box::new(name.key),
                    }),
                };
            }
        }
        match self.create(id, super::new_incarnation()).await? {
            Fenced::Applied(key) => Ok(key),
            Fenced::Deposed { fence } => Err(Error::Deposed { fence }),
            Fenced::Stale(StaleWrite {
                current: Some(StreamAvailability::Active(key)),
                ..
            }) => Ok(key),
            Fenced::Stale(StaleWrite {
                current: Some(StreamAvailability::Unavailable(last)),
                ..
            }) => Err(Error::StreamUnavailable {
                last: Box::new(last),
            }),
            Fenced::Stale(StaleWrite { current: None, .. }) => Err(Error::StoreCorrupt(
                "stream creation found neither a name nor room for one".into(),
            )),
        }
    }

    async fn find_stream(&self, id: &StreamId) -> Result<Option<StreamKey>> {
        let client = self.connection().await?;
        match self.name(&**client, id).await? {
            None => Ok(None),
            Some(name) if name.active.is_some() => Ok(Some(name.key)),
            Some(name) => Err(Error::StreamUnavailable {
                last: Box::new(name.key),
            }),
        }
    }

    async fn append_atomic(&self, stream: &StreamKey, event: NewEvent) -> Result<AppendReceipt> {
        match self.append_items(&[(stream, &event)]).await? {
            Fenced::Applied(mut receipts) => Ok(receipts.remove(0)),
            Fenced::Deposed { fence } => Err(Error::Deposed { fence }),
            Fenced::Stale(stale) => Err(match stale.current {
                Some(StreamAvailability::Active(current)) => Error::StaleIncarnation {
                    current: Box::new(StreamAvailability::Active(current)),
                },
                Some(StreamAvailability::Unavailable(last)) => Error::StreamUnavailable {
                    last: Box::new(last),
                },
                None => Error::StreamNotFound,
            }),
        }
    }

    async fn append_batch(&self, batch: &AppendBatch) -> Vec<Result<AppendReceipt>> {
        let count = batch.items().len();
        let items: Vec<_> = batch
            .items()
            .iter()
            .map(|item| (&item.stream, &item.event))
            .collect();
        match self.append_items(&items).await {
            Ok(Fenced::Applied(receipts)) => receipts.into_iter().map(Ok).collect(),
            Ok(Fenced::Deposed { fence }) => vec![Err(Error::Deposed { fence }); count],
            Ok(Fenced::Stale(_)) => self.append_each(batch).await,
            Err(error) if isolated_append_error(&error) => self.append_each(batch).await,
            Err(Error::CommitUnknown { .. }) => batch
                .items()
                .iter()
                .map(|item| {
                    Err(Error::CommitUnknown {
                        event_id: item.event.id.clone(),
                    })
                })
                .collect(),
            Err(error) if error.ends_runtime() => vec![Err(error); count],
            Err(error) => vec![
                Err(Error::StoreWriteFailed(format!(
                    "append batch rolled back: {error}"
                )));
                count
            ],
        }
    }

    async fn lookup_event(&self, stream: &StreamKey, id: &EventId) -> Result<Option<Arc<Record>>> {
        let mut client = self.connection().await?;
        let tx = self.snapshot(&mut client).await?;
        let (lifetime, _) = self.active(&tx, stream).await?;
        self.lookup_in(&tx, stream, lifetime, id).await
    }

    async fn bounds(&self, stream: &StreamKey) -> Result<Bounds> {
        let client = self.connection().await?;
        let (_, tail) = self.active(&**client, stream).await?;
        Ok(Bounds {
            floor: Cursor::new(stream.clone(), 0),
            tail: Cursor::new(stream.clone(), tail),
        })
    }

    async fn read_range(
        &self,
        stream: &StreamKey,
        after: u64,
        through: u64,
        limits: PageLimits,
    ) -> Result<Page> {
        if limits.max_records == 0 || limits.max_bytes == 0 {
            return Err(Error::InvalidConfig("page limits must be nonzero".into()));
        }
        let mut client = self.connection().await?;
        let client = self.snapshot(&mut client).await?;
        let (lifetime, tail) = self.active(&client, stream).await?;
        if after > tail || through > tail {
            return Err(Error::CursorAhead {
                tail: Cursor::new(stream.clone(), tail),
            });
        }
        if after > through {
            return Err(Error::InvalidConfig("after is beyond through".into()));
        }
        let page = |records: Vec<Arc<Record>>| {
            let next = records.last().map_or(after, |record| record.cursor.offset);
            Page {
                records,
                next_after: Cursor::new(stream.clone(), next),
                through: Cursor::new(stream.clone(), through),
                complete: next == through,
            }
        };
        if after == through {
            return Ok(page(Vec::new()));
        }
        let fetch =
            i64::try_from(limits.max_records.min((through - after) as usize)).unwrap_or(i64::MAX);
        let rows = client
            .query(
                &self.sql.read,
                &[
                    &lifetime,
                    &as_i64(after)?,
                    &as_i64(through)?,
                    &fetch,
                    &i64::try_from(limits.max_bytes).unwrap_or(i64::MAX),
                ],
            )
            .await
            .map_err(|e| sql_error("read records", e))?;
        let mut records = Vec::with_capacity(rows.len());
        let mut bytes = 0usize;
        let mut expected = after + 1;
        for row in rows {
            let offset = as_u64(row.get(0), "offset")?;
            if offset != expected {
                return Err(Error::StoreCorrupt(format!(
                    "missing committed record at offset {expected}"
                )));
            }
            let event = NewEvent {
                id: EventId::new(row.get::<_, &str>(1))
                    .map_err(|_| Error::StoreCorrupt("stored event id is invalid".into()))?,
                schema: SchemaRef {
                    id: SchemaId::new(row.get::<_, &str>(2))
                        .map_err(|_| Error::StoreCorrupt("stored schema is invalid".into()))?,
                    version: u32::try_from(row.get::<_, i64>(3)).map_err(|_| {
                        Error::StoreCorrupt("stored schema version is invalid".into())
                    })?,
                },
                payload: Payload::copy_from_slice(row.get(4)),
            };
            let size = event.accounted_bytes();
            if records.is_empty() && size > limits.max_bytes {
                return Err(Error::CapacityExceeded);
            }
            if bytes
                .checked_add(size)
                .is_none_or(|total| total > limits.max_bytes)
            {
                break;
            }
            bytes += size;
            records.push(Arc::new(Record {
                cursor: Cursor::new(stream.clone(), offset),
                event,
            }));
            expected += 1;
        }
        if records.is_empty() {
            return Err(Error::StoreCorrupt(format!(
                "missing committed record at offset {expected}"
            )));
        }
        Ok(page(records))
    }

    async fn close(&self) -> Result<()> {
        // Closing twice is fine, as for the memory store.
        self.closed.store(true, Ordering::Release);
        Ok(())
    }
}

#[async_trait]
impl LifecycleStore for PostgresStore {
    async fn change_lifecycle(&self, request: LifecycleRequest) -> Result<LifecycleReceipt> {
        self.lifecycle(request).await
    }

    async fn cleanup_retired(&self, limits: CleanupLimits) -> Result<CleanupProgress> {
        if limits.max_records == 0 || limits.max_bytes == 0 {
            return Err(Error::InvalidConfig(
                "cleanup limits must be nonzero".into(),
            ));
        }
        if self
            .options
            .max_record_bytes
            .checked_add(256)
            .is_none_or(|maximum| maximum > limits.max_bytes)
        {
            return Err(Error::InvalidConfig(
                "cleanup bytes must fit one maximum-size stored record".into(),
            ));
        }
        let mut client = self.connection().await?;
        let tx = self.begin(&mut client).await?;
        self.lock(&tx, 0).await?;
        let Some(lifetime) = tx
            .query_opt(&self.sql.oldest_retired, &[])
            .await
            .map_err(|e| sql_error("find retired lifetime", e))?
        else {
            let _ = tx.rollback().await;
            return Ok(CleanupProgress {
                stream: None,
                removed_records: 0,
                removed_bytes: 0,
                remaining: false,
            });
        };
        let id: i64 = lifetime.get(0);
        let stream = StreamKey {
            id: StreamId::new(lifetime.get::<_, &str>(1))
                .map_err(|_| Error::StoreCorrupt("retired name is invalid".into()))?,
            incarnation: incarnation(lifetime.get(2))?,
        };
        let rows = tx
            .query(
                &self.sql.retired_records,
                &[&id, &i64::try_from(limits.max_records).unwrap_or(i64::MAX)],
            )
            .await
            .map_err(|e| sql_error("read retired records", e))?;
        let mut removed_records = 0usize;
        let mut removed_bytes = 0usize;
        let mut last = None;
        for row in rows {
            let charge = usize::try_from(row.get::<_, i32>(1))
                .map_err(|_| Error::StoreCorrupt("record size is negative".into()))?
                + 128
                + 256;
            if removed_records == 0 && charge > limits.max_bytes {
                return Err(Error::CapacityExceeded);
            }
            if removed_bytes + charge > limits.max_bytes {
                break;
            }
            removed_records += 1;
            removed_bytes += charge;
            last = Some(row.get::<_, i64>(0));
        }
        if let Some(last) = last {
            tx.execute(&self.sql.delete_records, &[&id, &last])
                .await
                .map_err(|e| sql_error("delete retired records", e))?;
        }
        let more: bool = tx
            .query_one(&self.sql.lifetime_has_records, &[&id])
            .await
            .map_err(|e| sql_error("check retired records", e))?
            .get(0);
        if !more {
            tx.execute(&self.sql.delete_lifetime, &[&id])
                .await
                .map_err(|e| sql_error("delete retired lifetime", e))?;
        }
        let remaining: bool = tx
            .query_one(&self.sql.any_retired, &[])
            .await
            .map_err(|e| sql_error("check retired lifetimes", e))?
            .get(0);
        tx.commit()
            .await
            .map_err(|e| sql_error("commit cleanup", e))?;
        Ok(CleanupProgress {
            stream: Some(stream),
            removed_records,
            removed_bytes,
            remaining,
        })
    }
}

#[async_trait]
impl FencedStore for PostgresStore {
    fn epoch(&self) -> FenceEpoch {
        self.options.fence
    }

    async fn fence(&self) -> Result<FenceEpoch> {
        let client = self.connection().await?;
        self.read_fence(&**client).await
    }

    async fn append_fenced(&self, batch: &AppendBatch) -> Result<Fenced<Vec<AppendReceipt>>> {
        let items: Vec<_> = batch
            .items()
            .iter()
            .map(|item| (&item.stream, &item.event))
            .collect();
        self.append_items(&items).await
    }

    async fn lifecycle_fenced(
        &self,
        request: LifecycleRequest,
    ) -> Result<Fenced<LifecycleReceipt>> {
        match self.lifecycle(request).await {
            Ok(receipt) => Ok(Fenced::Applied(receipt)),
            Err(Error::Deposed { fence }) => Ok(Fenced::Deposed { fence }),
            Err(error) => StaleWrite::from_error(0, error).map(Fenced::Stale),
        }
    }

    async fn import_stream(&self, import: &StreamImport) -> Result<Fenced<Bounds>> {
        import.validate(self.options.max_record_bytes)?;
        let stream = &import.stream;
        let mut client = self.connection().await?;
        let tx = self.begin(&mut client).await?;
        let revision = match self.lock(&tx, 1).await {
            Ok(revision) => revision,
            Err(Error::Deposed { fence }) => return Ok(Fenced::Deposed { fence }),
            Err(error) => return Err(error),
        };
        let lifetime = if import.after == 0 {
            if let Some(name) = self.name(&tx, &stream.id).await? {
                let _ = tx.rollback().await;
                return Ok(Fenced::Stale(StaleWrite {
                    index: 0,
                    current: Some(name.availability()),
                }));
            }
            if tx
                .query_one(
                    &self.sql.lifetime_held,
                    &[&stream.id.as_str(), &stream.incarnation.0.as_slice()],
                )
                .await
                .map_err(|e| sql_error("check retired identity", e))?
                .get::<_, bool>(0)
            {
                let _ = tx.rollback().await;
                return Ok(Fenced::Stale(StaleWrite {
                    index: 0,
                    current: Some(StreamAvailability::Unavailable(stream.clone())),
                }));
            }
            tx.execute(
                &self.sql.insert_lifetime,
                &[
                    &revision,
                    &stream.id.as_str(),
                    &stream.incarnation.0.as_slice(),
                ],
            )
            .await
            .map_err(|e| sql_error("create imported lifetime", e))?;
            self.set_name(
                &tx,
                stream,
                NameWrite {
                    active: Some(revision),
                    removed: false,
                    position: revision,
                    revision,
                    tail: 0,
                },
            )
            .await?;
            revision
        } else {
            match self.active(&tx, stream).await {
                Ok((lifetime, tail)) if tail == import.after => lifetime,
                Ok(_) => {
                    let _ = tx.rollback().await;
                    return Ok(Fenced::Stale(StaleWrite {
                        index: 0,
                        current: Some(StreamAvailability::Active(stream.clone())),
                    }));
                }
                Err(error) => return StaleWrite::from_error(0, error).map(Fenced::Stale),
            }
        };
        let mut tail = import.after;
        for event in &import.events {
            let receipt = self.stage(&tx, stream, lifetime, tail, event).await?;
            if receipt.kind != AppendKind::Inserted {
                return Err(Error::IdempotencyConflict {
                    event_id: event.id.clone(),
                });
            }
            tail += 1;
        }
        self.set_tail(&tx, &stream.id, tail, revision).await?;
        let first = import.events[0].id.clone();
        self.commit(tx, || Error::CommitUnknown { event_id: first })
            .await?;
        Ok(Fenced::Applied(Bounds {
            floor: Cursor::new(stream.clone(), 0),
            tail: Cursor::new(stream.clone(), tail),
        }))
    }

    async fn remove_stream(&self, stream: &StreamKey) -> Result<Fenced<()>> {
        let mut client = self.connection().await?;
        let tx = self.begin(&mut client).await?;
        let revision = match self.lock(&tx, 1).await {
            Ok(revision) => revision,
            Err(Error::Deposed { fence }) => return Ok(Fenced::Deposed { fence }),
            Err(error) => return Err(error),
        };
        let Some(name) = self.name(&tx, &stream.id).await? else {
            let _ = tx.rollback().await;
            return Ok(Fenced::Stale(StaleWrite {
                index: 0,
                current: None,
            }));
        };
        if name.key != *stream {
            let _ = tx.rollback().await;
            return Ok(Fenced::Stale(StaleWrite {
                index: 0,
                current: Some(name.availability()),
            }));
        }
        if let Some(active) = name.active {
            tx.execute(&self.sql.retire, &[&active, &revision])
                .await
                .map_err(|e| sql_error("retire removed lifetime", e))?;
        }
        let position = self.position(&tx, &stream.id).await?;
        self.set_name(
            &tx,
            stream,
            NameWrite {
                active: None,
                removed: true,
                position,
                revision,
                tail: 0,
            },
        )
        .await?;
        self.commit(tx, || {
            Error::StoreWriteFailed("stream removal commit outcome unknown".into())
        })
        .await?;
        Ok(Fenced::Applied(()))
    }
}

#[async_trait]
impl StreamCatalog for PostgresStore {
    async fn streams(&self, prefix: &str, after: u64, limit: usize) -> Result<StreamPage> {
        validate_listing_limit(limit)?;
        let client = self.connection().await?;
        let upper = prefix_upper_bound(prefix);
        let rows = client
            .query(
                &self.sql.streams,
                &[
                    &prefix,
                    &upper,
                    &i64::try_from(after).unwrap_or(i64::MAX),
                    &(limit as i64 + 1),
                ],
            )
            .await
            .map_err(|e| sql_error("list streams", e))?;
        let mut streams = Vec::with_capacity(rows.len());
        for row in &rows {
            streams.push(StreamListing {
                stream: StreamKey {
                    id: StreamId::new(row.get::<_, &str>(0))
                        .map_err(|_| Error::StoreCorrupt("listed name is invalid".into()))?,
                    incarnation: incarnation(row.get(1))?,
                },
                position: as_u64(row.get(2), "position")?,
            });
        }
        let complete = streams.len() <= limit;
        streams.truncate(limit);
        Ok(StreamPage { streams, complete })
    }
}

#[async_trait]
impl ChangeFeed for PostgresStore {
    async fn changes_since(&self, after: Revision, limit: usize) -> Result<ChangePage> {
        validate_listing_limit(limit)?;
        let mut client = self.connection().await?;
        // One snapshot for the rows and the store revision.
        let tx = self.snapshot(&mut client).await?;
        let rows = tx
            .query(
                &self.sql.changes,
                &[
                    &i64::try_from(after.0).unwrap_or(i64::MAX),
                    &(limit as i64 + 1),
                ],
            )
            .await
            .map_err(|e| sql_error("list changes", e))?;
        let mut changes = Vec::with_capacity(rows.len());
        for row in &rows {
            changes.push(StreamChange {
                stream: StreamKey {
                    id: StreamId::new(row.get::<_, &str>(0))
                        .map_err(|_| Error::StoreCorrupt("changed name is invalid".into()))?,
                    incarnation: incarnation(row.get(1))?,
                },
                active: row.get(2),
                tail: as_u64(row.get(3), "tail")?,
                revision: Revision(as_u64(row.get(4), "revision")?),
            });
        }
        let complete = changes.len() <= limit;
        changes.truncate(limit);
        let through = if complete {
            let current: i64 = tx
                .query_one(&self.sql.revision, &[])
                .await
                .map_err(|e| sql_error("read revision", e))?
                .get(0);
            Revision(as_u64(current, "revision")?.max(after.0))
        } else {
            changes.last().map_or(after, |change| change.revision)
        };
        let _ = tx.commit().await;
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

fn isolated_append_error(error: &Error) -> bool {
    matches!(
        error,
        Error::PayloadTooLarge
            | Error::StreamNotFound
            | Error::StaleIncarnation { .. }
            | Error::StreamUnavailable { .. }
            | Error::IdempotencyConflict { .. }
            | Error::OffsetOverflow
            | Error::CapacityExceeded
    )
}
