---- MODULE ChangeFeed ----
EXTENDS Naturals, FiniteSets
\* Two writers commit changes to one store. Each commit takes the next store
\* revision. A reader keeps a cursor and reads every change after it. Wakes are
\* hints: they may be lost or repeated, so the reader also polls.
CONSTANTS MaxRevision
Writers == {1, 2}
VARIABLES revision, visible, holder, allocated, committed, cursor, delivered, woken
vars == <<revision, visible, holder, allocated, committed, cursor, delivered, woken>>

Max(a, b) == IF a > b THEN a ELSE b
Min(S) == CHOOSE r \in S : \A s \in S : r <= s

Init == /\ revision = 0
        /\ visible = 0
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
               /\ UNCHANGED <<visible, committed, cursor, delivered, woken>>

Commit(w) == /\ allocated[w] # 0
             /\ committed' = committed \cup {allocated[w]}
             \* The store row's revision commits with the write.
             /\ visible' = Max(visible, allocated[w])
             /\ allocated' = [allocated EXCEPT ![w] = 0]
             /\ holder' = IF holder = w THEN 0 ELSE holder
             /\ woken' = TRUE
             /\ UNCHANGED <<revision, cursor, delivered>>

\* A rolled-back write leaves a gap in the revisions; readers skip gaps safely.
Abort(w) == /\ allocated[w] # 0
            /\ allocated' = [allocated EXCEPT ![w] = 0]
            /\ holder' = IF holder = w THEN 0 ELSE holder
            /\ UNCHANGED <<revision, visible, committed, cursor, delivered, woken>>

LoseWake == /\ woken /\ woken' = FALSE
            /\ UNCHANGED <<revision, visible, holder, allocated, committed, cursor, delivered>>

\* Woken or on its poll timer, the reader reads one page after its cursor, in
\* one snapshot. A page holds at most one change here (the smallest fresh
\* revision). A page that holds every fresh change is complete, and then the
\* cursor moves to the store's committed revision read in the same snapshot.
Read == LET fresh == {r \in committed : r > cursor} IN
        /\ IF fresh = {}
           THEN /\ cursor' = Max(cursor, visible)
                /\ UNCHANGED delivered
           ELSE LET next == Min(fresh) IN
                /\ delivered' = delivered \cup {next}
                /\ cursor' = IF fresh = {next} THEN Max(next, visible) ELSE next
        /\ woken' = FALSE
        /\ UNCHANGED <<revision, visible, holder, allocated, committed>>

Next == LoseWake \/ Read \/ \E w \in Writers : Allocate(w) \/ Commit(w) \/ Abort(w)
Spec == Init /\ [][Next]_vars

\* A committed change at or below the cursor was delivered: none is skipped.
NoSkippedChange == \A r \in committed : r <= cursor => r \in delivered
\* Only committed changes are delivered.
DeliversCommitted == delivered \subseteq committed
====
