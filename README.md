# Event stream

A Rust library for an ordered, append-only list of events. You append events,
read them back from any point, and follow new ones live. A reader that falls
behind or reconnects catches up from where it stopped, then switches to live
events in the same order.

Your application decides what an event means and what bytes it holds. The
library decides the order and keeps the history. Storage plugs in through the
`EventStore` trait: an in-memory store and an optional SQLite store come with
it.

**Status:** work in progress, not published. What is left is listed in the
[completion audit](docs/adr/001-event-stream/completion-audit.md). The SQLite
store survives a process restart on the macOS setup we tested. It is not
proven to survive power loss.

## Get started

You need Rust 1.85+.

```sh
cargo test --locked --all-features --all-targets
cargo run --locked --example custom_store
cargo run --locked --example projection_reconnect
```

No features are on by default. Turn on what you need:

| Feature | Adds |
|---|---|
| `sqlite` | The SQLite store (SQLite is bundled). |
| `codec` | Decoding events from a byte stream as it arrives. |
| `snapshots` | Saving snapshots and recovering from them. |
| `test-support` | Pause points for crash tests. Not for normal builds. |

## How the code is laid out

- `src/domain/`: events, stream ids and cursors. Standard library only.
- `src/application/`: the use cases and the traits (ports) that storage
  implements.
- `src/infrastructure/`: the memory and SQLite stores.
- `src/ingestion/`: optional decoding of incoming bytes.
- `verification/`: a separate desktop app that runs test scenarios and shows
  the results. Run `just` to list its commands, and `just verify` to open it.

## Learn more

- [Context guide](docs/adr/001-event-stream/context.md): start here if event
  streams are new to you.
- [State atlas](docs/state/README.md): how each part changes state, with model
  checks.
- [Operations guide](docs/operations.md): SQLite backup, restore and catch-up
  walkthroughs.
- [ADR 0001](docs/adr/001-event-stream/adr.md) and the
  [roadmap of later ADRs](docs/adr/README.md).
- [SQLite evidence](docs/adr/001-event-stream/sqlite-evidence.md) and
  [release checks](docs/adr/001-event-stream/release-checks.md).
- [AGENTS.md](AGENTS.md): coding, testing and writing rules.
