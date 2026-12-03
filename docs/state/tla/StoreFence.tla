---- MODULE StoreFence ----
EXTENDS Naturals, Sequences
\* Two store handles share one store. Each handle is opened by a leader with
\* an epoch from the lease. Open raises the store's single fence, then replays.
\* A write checks the fence inside its own transaction.
CONSTANTS MaxLog
Writers == {1, 2}
VARIABLES fence, nextEpoch, epoch, phase, log, seen, pending
vars == <<fence, nextEpoch, epoch, phase, log, seen, pending>>

Max(a, b) == IF a > b THEN a ELSE b

Init == /\ fence = 0
        /\ nextEpoch = 1
        /\ epoch = [w \in Writers |-> 0]
        /\ phase = [w \in Writers |-> "idle"]
        /\ log = <<>>
        /\ seen = [w \in Writers |-> 0]
        /\ pending = [w \in Writers |-> FALSE]

\* The lease hands out each epoch once, in increasing order.
Acquire(w) == /\ phase[w] = "idle" /\ nextEpoch <= 2
              /\ epoch' = [epoch EXCEPT ![w] = nextEpoch]
              /\ nextEpoch' = nextEpoch + 1
              /\ phase' = [phase EXCEPT ![w] = "acquired"]
              /\ UNCHANGED <<fence, log, seen, pending>>

\* Open: raise the fence to this epoch, or learn the handle is deposed.
Raise(w) == /\ phase[w] = "acquired"
            /\ IF epoch[w] >= fence
               THEN /\ fence' = Max(fence, epoch[w])
                    /\ phase' = [phase EXCEPT ![w] = "raised"]
               ELSE /\ phase' = [phase EXCEPT ![w] = "deposed"]
                    /\ UNCHANGED fence
            /\ UNCHANGED <<nextEpoch, epoch, log, seen, pending>>

\* Replay reads every committed record.
Replay(w) == /\ phase[w] = "raised"
             /\ phase' = [phase EXCEPT ![w] = "replayed"]
             /\ seen' = [seen EXCEPT ![w] = Len(log)]
             /\ UNCHANGED <<fence, nextEpoch, epoch, log, pending>>

\* A write may check early to refuse fast. That early check proves nothing.
Begin(w) == /\ phase[w] = "replayed" /\ ~pending[w]
            /\ epoch[w] >= fence
            /\ pending' = [pending EXCEPT ![w] = TRUE]
            /\ UNCHANGED <<fence, nextEpoch, epoch, phase, log, seen>>

\* The authoritative check runs inside the commit transaction.
Commit(w) == /\ pending[w] /\ Len(log) < MaxLog
             /\ epoch[w] >= fence
             /\ log' = Append(log, epoch[w])
             /\ pending' = [pending EXCEPT ![w] = FALSE]
             /\ UNCHANGED <<fence, nextEpoch, epoch, phase, seen>>

\* The in-transaction check refused the write: nothing is stored.
Refuse(w) == /\ pending[w]
             /\ epoch[w] < fence
             /\ pending' = [pending EXCEPT ![w] = FALSE]
             /\ UNCHANGED <<fence, nextEpoch, epoch, phase, log, seen>>

Next == \E w \in Writers : Acquire(w) \/ Raise(w) \/ Replay(w) \/ Begin(w) \/ Commit(w) \/ Refuse(w)
Spec == Init /\ [][Next]_vars

\* Committed epochs never go down: no write lands below a raised fence.
NoWriteBelowFence == \A i, j \in 1..Len(log) : i < j => log[i] <= log[j]
\* After a leader replays, no older leader's record can appear after its replay point.
ReplayComplete == \A w \in Writers :
    phase[w] = "replayed" => \A i \in 1..Len(log) : log[i] < epoch[w] => i <= seen[w]
\* The fence only ever moves up, and never past an epoch that was handed out.
FenceBounded == fence < nextEpoch
====
