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
