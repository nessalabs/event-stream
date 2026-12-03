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
