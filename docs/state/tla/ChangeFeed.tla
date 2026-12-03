---- MODULE ChangeFeed ----
EXTENDS Naturals, FiniteSets
\* Two writers commit changes to one store. Each commit takes the next store
\* revision. A reader keeps a cursor and reads every change after it. Wakes are
\* hints: they may be lost or repeated, so the reader also polls.
CONSTANTS MaxRevision
Writers == {1, 2}
VARIABLES revision, holder, allocated, committed, cursor, delivered, woken
vars == <<revision, holder, allocated, committed, cursor, delivered, woken>>

Init == /\ revision = 0
        /\ holder = 0
        /\ allocated = [w \in Writers |-> 0]
        /\ committed = {}
        /\ cursor = 0
        /\ delivered = {}
        /\ woken = FALSE

\* A write takes the store row (the same row that holds the fence) and the next
\* revision. The row stays taken until the transaction ends.
Allocate(w) == /\ allocated[w] = 0 /\ revision < MaxRevision
               /\ holder = 0
               /\ holder' = w
               /\ revision' = revision + 1
               /\ allocated' = [allocated EXCEPT ![w] = revision + 1]
               /\ UNCHANGED <<committed, cursor, delivered, woken>>

Commit(w) == /\ allocated[w] # 0
             /\ committed' = committed \cup {allocated[w]}
             /\ allocated' = [allocated EXCEPT ![w] = 0]
             /\ holder' = IF holder = w THEN 0 ELSE holder
             /\ woken' = TRUE
             /\ UNCHANGED <<revision, cursor, delivered>>

\* A rolled-back write leaves a gap in the revisions; readers skip gaps safely.
Abort(w) == /\ allocated[w] # 0
            /\ allocated' = [allocated EXCEPT ![w] = 0]
            /\ holder' = IF holder = w THEN 0 ELSE holder
            /\ UNCHANGED <<revision, committed, cursor, delivered, woken>>

LoseWake == /\ woken /\ woken' = FALSE
            /\ UNCHANGED <<revision, holder, allocated, committed, cursor, delivered>>

\* Woken or on its poll timer, the reader reads changes after its cursor and
\* moves the cursor to the highest committed revision it saw.
Read == LET fresh == {r \in committed : r > cursor} IN
        /\ fresh # {}
        /\ delivered' = delivered \cup fresh
        /\ cursor' = CHOOSE r \in fresh : \A s \in fresh : s <= r
        /\ woken' = FALSE
        /\ UNCHANGED <<revision, holder, allocated, committed>>

Next == LoseWake \/ Read \/ \E w \in Writers : Allocate(w) \/ Commit(w) \/ Abort(w)
Spec == Init /\ [][Next]_vars

\* A committed change at or below the cursor was delivered: none is skipped.
NoSkippedChange == \A r \in committed : r <= cursor => r \in delivered
\* Only committed changes are delivered.
DeliversCommitted == delivered \subseteq committed
====
