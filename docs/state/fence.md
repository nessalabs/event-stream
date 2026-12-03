---
id: "fence"
title: "Hand a store to a new leader"
kind: "flow"
status: "implemented"
summary: "One fence per store: open raises it before replay, and every write
  checks it inside its own transaction."
parent: "events"
sources:
  [
    "src/application/fence.rs",
    "src/domain/fence.rs",
    "src/infrastructure/memory_fence.rs",
    "src/infrastructure/sqlite_fence.rs",
    "src/infrastructure/postgres.rs",
    "tests/common/fence.rs"
  ]
sourceRevision: "a1dc53fe988ac32fd7f1cdd3651e94546fbca5cd"
diagramLinks: {}
model: { "spec": "tla/StoreFence.tla", "config": "tla/StoreFence.cfg" }
diagramDetails:
  [
    {
        "diagram": 0,
        "node": "Deposed",
        "section": "A deposed handle stores nothing"
      }
  ]
modelCheck:
  sourceRevision: "a1dc53fe988ac32fd7f1cdd3651e94546fbca5cd"
  checker: tlc-1.7.4
  date: 2026-12-03T20:55:21.343Z
  config: tla/StoreFence.cfg
  modelDigest: 4d146b91240082cfb1f81305d7af980a51aa7fa9a63be59cfe53f43529cc7db5
  states: 215
  held:
    - NoWriteBelowFence
    - ReplayComplete
    - FenceBounded
  broke: []
  unchecked: []
---
# Hand a store to a new leader without losing a write

Several processes may open the same store, but only one may write at a time. A
leader gets an epoch from its lease (epoch 7, say) and opens each store with it.
Opening raises the store's single fence to 7 before the handle reads anything,
so the leader always replays after the fence is up. Every write then checks the
fence inside the same transaction that stores its rows. An old leader still
holding epoch 6 is deposed: its next write is refused and nothing it sends is
stored.

```mermaid
stateDiagram-v2
    [*] --> Acquired: lease hands out an epoch
    Acquired --> Raised: open raises the fence to the epoch
    Acquired --> Deposed: the fence is already above the epoch
    Raised --> Replayed: read every committed record
    Replayed --> Replayed: write checks the fence in its transaction
    Replayed --> Deposed: a newer leader raised the fence
    Deposed --> [*]: writes refused, runtime stops
```

## A deposed handle stores nothing

The order matters. If a leader replayed first and raised the fence second, an
old leader's write could commit in between and the new leader would never see
it. A check made before the transaction proves nothing either: the fence can
rise between the check and the commit. So the check that counts is the one inside
the commit. In Postgres the write's first statement updates the store row only
when `fence <= epoch`; that also takes the row lock, so a raise waits for a write
already in flight. SQLite holds an exclusive file lock while a handle is open,
which makes the check at open equivalent. The memory store's mutex is its
transaction.

Fenced writes (`append_fenced`, `lifecycle_fenced`, `import_stream`,
`remove_stream`) return `Applied`, `Stale` when a named precondition no longer
holds, or `Deposed`. The older `EventStore` writes return `Error::Deposed`, and a
runtime whose store is deposed stops and tells its subscribers. The contract in
`tests/common/fence.rs` runs on memory, SQLite and Postgres, including two
runtimes on one store where the older one is deposed mid-stream.

StoreFence models two leaders, a lease that hands out increasing epochs, and a
log of at most three records. It checks that committed epochs never go down,
that no older leader's record appears after a newer leader's replay point, and
that the fence never passes an epoch the lease handed out. Three negative
controls each break the model: replay before the raise, a write with only the
early check, and an open that does not raise the fence. Lease expiry and clocks
are outside this model; the lease owns them. So is the rule that each epoch goes
to one holder: the fence tells epochs apart, not handles, so two handles opened
with the same epoch could both write.

A frozen leader must not stall the hand-over either. In Postgres a write holds
the store row until it commits, so every write and every open runs with
`lock_timeout` (an open that waits longer returns `Overloaded`, and the new
leader tries again) and `idle_in_transaction_session_timeout` (Postgres ends a
write transaction that went quiet, which frees the row).
