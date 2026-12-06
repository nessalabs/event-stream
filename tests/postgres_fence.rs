#![cfg(feature = "postgres")]
//! Runs the shared contracts against a real Postgres. Set
//! `EVENT_STREAM_POSTGRES_URL` (for example
//! `host=localhost user=postgres password=postgres dbname=es_test`); without
//! it these tests pass without running, so a plain `--all-features` run works
//! on a machine with no database.

mod common;

use async_trait::async_trait;
use event_stream::infrastructure::{
    PostgresConnection, PostgresConnections, PostgresOptions, PostgresStore,
};
use event_stream::*;
use std::sync::Arc;

struct Connect(String);

#[async_trait]
impl PostgresConnections for Connect {
    async fn connection(&self) -> Result<PostgresConnection> {
        let (client, connection) = tokio_postgres::connect(&self.0, tokio_postgres::NoTls)
            .await
            .map_err(|error| Error::StoreWriteFailed(error.to_string()))?;
        tokio::spawn(connection);
        Ok(Box::new(Box::new(client)))
    }
}

fn database() -> Option<Arc<dyn PostgresConnections>> {
    let url = std::env::var("EVENT_STREAM_POSTGRES_URL").ok()?;
    Some(Arc::new(Connect(url)))
}

fn schema(label: &str) -> String {
    format!("es_{label}_{}", uuid::Uuid::new_v4().simple())
}

fn options(connections: Arc<dyn PostgresConnections>, label: &str) -> PostgresOptions {
    PostgresOptions::new(connections, schema(label))
}

struct PostgresFence(PostgresOptions);

impl common::fence::FenceHarness for PostgresFence {
    type Store = PostgresStore;
    fn options(&self, epoch: FenceEpoch) -> PostgresOptions {
        PostgresOptions {
            fence: epoch,
            ..self.0.clone()
        }
    }
    fn concurrent(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn postgres_event_store_contract() {
    let Some(db) = database() else { return };
    common::event_store_contract!(PostgresStore::open(options(db, "contract")));
}

#[tokio::test]
async fn postgres_lifecycle_store_contract() {
    let Some(db) = database() else { return };
    common::lifecycle_store_contract!(PostgresStore::open(options(db, "lifecycle")));
}

#[tokio::test]
async fn postgres_store_passes_fence_contract() {
    let Some(db) = database() else { return };
    common::fence::run_fence_contract(PostgresFence(options(db, "fence"))).await;
}

/// A leader frozen in the middle of a write holds the store row. The next
/// leader's open must give up after `lock_timeout` instead of waiting until
/// the server notices, and Postgres frees the row once the frozen
/// transaction has been idle past `idle_in_transaction_timeout`.
#[tokio::test]
async fn frozen_writer_cannot_block_the_next_leader_forever() {
    let Ok(url) = std::env::var("EVENT_STREAM_POSTGRES_URL") else {
        return;
    };
    let base = PostgresOptions {
        lock_timeout: std::time::Duration::from_millis(300),
        idle_in_transaction_timeout: std::time::Duration::from_millis(1500),
        ..options(Arc::new(Connect(url.clone())), "frozen")
    };
    let old = PostgresStore::open(PostgresOptions {
        fence: FenceEpoch(1),
        ..base.clone()
    })
    .await
    .unwrap();
    drop(old);
    // A frozen writer: it took the store row inside a write transaction
    // with the store's own limits, then stopped answering.
    let (mut frozen, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    let connection = tokio::spawn(connection);
    let tx = frozen.transaction().await.unwrap();
    tx.batch_execute(&format!(
        "SET LOCAL idle_in_transaction_session_timeout = 1500;
         UPDATE \"{}\".es_store SET revision = revision WHERE singleton",
        base.schema
    ))
    .await
    .unwrap();
    std::mem::forget(tx);

    let started = std::time::Instant::now();
    let refused = PostgresStore::open(PostgresOptions {
        fence: FenceEpoch(2),
        ..base.clone()
    })
    .await;
    assert!(
        matches!(refused, Err(Error::Overloaded)),
        "{:?}",
        refused.err()
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(5));

    // Postgres ends the idle transaction; the next open goes through.
    let reopened = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            match PostgresStore::open(PostgresOptions {
                fence: FenceEpoch(2),
                ..base.clone()
            })
            .await
            {
                Ok(store) => break store,
                Err(Error::Overloaded) => {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await
                }
                Err(error) => panic!("unexpected open error: {error}"),
            }
        }
    })
    .await
    .expect("the frozen transaction is ended by Postgres");
    assert_eq!(reopened.fence().await.unwrap(), FenceEpoch(2));
    connection.abort();
}

#[tokio::test]
async fn a_batch_commits_all_its_events_or_none() {
    let Ok(url) = std::env::var("EVENT_STREAM_POSTGRES_URL") else {
        return;
    };
    let base = options(Arc::new(Connect(url.clone())), "batch");
    let store = PostgresStore::open(base.clone()).await.unwrap();
    let stream = store
        .create_if_absent(&StreamId::new("save").unwrap())
        .await
        .unwrap();
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
        .batch_execute(&format!(
            "CREATE FUNCTION \"{s}\".refuse_complete() RETURNS trigger AS $$
               BEGIN
                 IF NEW.event_id = 'complete' THEN RAISE EXCEPTION 'refused'; END IF;
                 RETURN NEW;
               END $$ LANGUAGE plpgsql;
             CREATE TRIGGER refuse_complete BEFORE INSERT ON \"{s}\".es_records
               FOR EACH ROW EXECUTE FUNCTION \"{s}\".refuse_complete();",
            s = base.schema
        ))
        .await
        .unwrap();
    let batch = |ids: &[&str]| {
        AppendBatch::new(
            ids.iter()
                .map(|id| AppendRequest {
                    stream: stream.clone(),
                    event: common::event(id, b"x"),
                })
                .collect(),
            AppendBatchLimits {
                max_records: 64,
                max_bytes: 1024 * 1024,
            },
        )
        .unwrap()
    };

    let refused = store.append_batch(&batch(&["unit", "complete"])).await;
    assert!(refused.iter().all(Result::is_err), "{refused:?}");
    assert_eq!(store.bounds(&stream).await.unwrap().tail.offset, 0);

    client
        .batch_execute(&format!(
            "DROP TRIGGER refuse_complete ON \"{}\".es_records",
            base.schema
        ))
        .await
        .unwrap();
    let before = store.changes_since(Revision(0), 64).await.unwrap().through;
    let applied = store.append_batch(&batch(&["unit", "complete"])).await;
    assert!(applied.iter().all(Result::is_ok), "{applied:?}");
    assert_eq!(store.bounds(&stream).await.unwrap().tail.offset, 2);
    let after = store.changes_since(before, 64).await.unwrap().through;
    assert_eq!(after.0, before.0 + 1);
}

/// A wiped store must not be open to the epoch that held it before the wipe.
/// `recreate_in` leaves an empty store whose fence is already raised, and
/// does nothing when the caller's transaction rolls back.
#[tokio::test]
async fn a_recreated_store_is_empty_and_refuses_the_older_epoch() {
    let Ok(url) = std::env::var("EVENT_STREAM_POSTGRES_URL") else {
        return;
    };
    let db = database().unwrap();
    let base = options(db, "recreate");
    let at = |epoch: u64| PostgresOptions {
        fence: FenceEpoch(epoch),
        ..base.clone()
    };
    let old = PostgresStore::open(at(3)).await.unwrap();

    let (mut client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let lifetimes = format!("\"{}\".es_lifetimes", base.schema);
    client
        .execute(
            &format!(
                "INSERT INTO {lifetimes}(lifetime,public_id,incarnation)
                 VALUES(1,'kept',decode(repeat('00',16),'hex'))"
            ),
            &[],
        )
        .await
        .unwrap();
    let count = format!("SELECT count(*) FROM {lifetimes}");

    let rolled_back = client.transaction().await.unwrap();
    PostgresStore::recreate_in(&rolled_back, &base.schema, FenceEpoch(9))
        .await
        .unwrap();
    rolled_back.rollback().await.unwrap();
    assert_eq!(old.fence().await.unwrap(), FenceEpoch(3));
    let rows: i64 = client.query_one(&count, &[]).await.unwrap().get(0);
    assert_eq!(rows, 1);

    let wipe = client.transaction().await.unwrap();
    PostgresStore::recreate_in(&wipe, &base.schema, FenceEpoch(9))
        .await
        .unwrap();
    wipe.commit().await.unwrap();

    assert!(matches!(
        PostgresStore::open(at(3)).await,
        Err(Error::Deposed {
            fence: FenceEpoch(9)
        })
    ));
    assert!(matches!(
        PostgresStore::open(at(8)).await,
        Err(Error::Deposed { .. })
    ));
    let new = PostgresStore::open(at(9)).await.unwrap();
    assert_eq!(new.fence().await.unwrap(), FenceEpoch(9));
    let rows: i64 = client.query_one(&count, &[]).await.unwrap().get(0);
    assert_eq!(rows, 0);

    let bad = client.transaction().await.unwrap();
    assert!(matches!(
        PostgresStore::recreate_in(&bad, "not a name", FenceEpoch(1)).await,
        Err(Error::InvalidConfig(_))
    ));
}

/// A role that owns the store's schema but may not create schemas can
/// recreate the store, and the schema and its new tables stay that role's.
#[tokio::test]
async fn a_role_that_owns_the_schema_recreates_the_store_without_creating_schemas() {
    let Ok(url) = std::env::var("EVENT_STREAM_POSTGRES_URL") else {
        return;
    };
    let (mut client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let name = schema("owned");
    let role = format!("{name}_role");
    client
        .batch_execute(&format!("CREATE ROLE \"{role}\" NOLOGIN"))
        .await
        .unwrap();
    client
        .batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS \"{name}\" AUTHORIZATION \"{role}\";
             CREATE TABLE IF NOT EXISTS \"{name}\".left_over(id integer);
             ALTER TABLE \"{name}\".left_over OWNER TO \"{role}\";"
        ))
        .await
        .unwrap();

    let wipe = client.transaction().await.unwrap();
    wipe.batch_execute(&format!("SET LOCAL ROLE \"{role}\""))
        .await
        .unwrap();
    let cannot_create: bool = wipe
        .query_one(
            "SELECT NOT has_database_privilege(current_user, current_database(), 'CREATE')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(cannot_create, "the role must not be able to create schemas");
    PostgresStore::recreate_in(&wipe, &name, FenceEpoch(4))
        .await
        .unwrap();
    wipe.commit().await.unwrap();

    let owners = client
        .query(
            "SELECT tablename::text, tableowner::text FROM pg_tables WHERE schemaname=$1",
            &[&name],
        )
        .await
        .unwrap();
    assert!(!owners.is_empty());
    for row in &owners {
        let (table, owner): (String, String) = (row.get(0), row.get(1));
        assert_ne!(table, "left_over", "every older table is dropped");
        assert_eq!(owner, role, "table {table}");
    }
    let owner: String = client
        .query_one(
            "SELECT pg_get_userbyid(nspowner)::text FROM pg_namespace WHERE nspname=$1",
            &[&name],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(owner, role);
    let fence: i64 = client
        .query_one(&format!("SELECT fence FROM \"{name}\".es_store"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(fence, 4);
    client
        .batch_execute(&format!(
            "DROP SCHEMA \"{name}\" CASCADE; DROP ROLE \"{role}\";"
        ))
        .await
        .unwrap();
}
