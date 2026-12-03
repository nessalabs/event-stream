---
id: "change-feed"
title: "Follow changes across processes"
kind: "flow"
status: "implemented"
summary: "Wake-then-read: a wake carries no data and may be lost, so readers
  read the feed after their revision and also poll."
parent: "events"
sources:
  [
    "src/application/fence.rs",
    "src/infrastructure/memory_fence.rs",
    "src/infrastructure/sqlite_fence.rs",
    "src/infrastructure/postgres.rs",
    "tests/common/fence.rs"
  ]
sourceRevision: "a1dc53fe988ac32fd7f1cdd3651e94546fbca5cd"
diagramLinks: {}
model: { "spec": "tla/ChangeFeed.tla", "config": "tla/ChangeFeed.cfg" }
diagramDetails:
  [
    {
        "diagram": 0,
        "node": "Read",
        "section": "Revisions are given out in commit order"
      }
  ]
modelCheck:
  sourceRevision: "a1dc53fe988ac32fd7f1cdd3651e94546fbca5cd"
  checker: tlc-1.7.4
  date: 2026-12-03T20:55:14.493Z
  config: tla/ChangeFeed.cfg
  modelDigest: a8ec6252af5c6076de65b05ae7f564b3cdd22aee83d750b6b0a128038f04ad3c
  states: 83
  held:
    - NoSkippedChange
    - DeliversCommitted
  broke: []
  unchecked: []
---
# Follow a store's changes without trusting wakes

A follower that serves reads, or a leader that just took over, needs to know
which streams changed since it last looked. It keeps a revision and asks the
store for every stream name changed after it. Each changed name comes back once,
at its latest revision, with its current key, tail and whether it is active.
A wake only says "something may have changed, read again". Wakes may be lost or
repeated, so a reader also reads on a poll timer.

```mermaid
flowchart TD
    Write[Committed write] --> Wake[Wake: no data, may be lost]
    Wake --> Read[Read changes after my revision]
    Poll[Poll timer] --> Read
    Read --> Apply[Apply each changed name]
    Apply --> Cursor[Keep the page's through revision]
    Cursor --> Wait[Wait for a wake or the timer]
    Wait --> Read
```

## Revisions are given out in commit order

A reader that moves its cursor past a revision must never see a smaller revision
commit later. Each adapter makes that hold the same way: the revision is taken
while holding the store's write lock, and the lock is held until commit. In
Postgres that is the store row every write updates first (the same row that
holds the fence). A rolled-back write leaves a gap, which readers skip safely.
The page's `through` revision is read in the same snapshot as its changes, so
when `complete` is true every change up to `through` has been delivered.

`ChangeFeed::wake` wakes readers for writes made through the same handle.
Writes from other processes wake them only through the deployment's notifier;
the Postgres adapter can run `pg_notify` with an empty payload in each write's
transaction for that.

ChangeFeed models two writers and one reader over three revisions, with lost
wakes and aborted writes. It checks that no change at or below the cursor was
skipped and that only committed changes are delivered. Two negative controls
break it: taking a revision without holding the write lock, and moving the
cursor to the newest allocated revision instead of the newest one read.
