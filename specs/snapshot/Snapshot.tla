------------------------------ MODULE Snapshot ------------------------------
EXTENDS Integers, Sequences, FiniteSets
CONSTANT Fault

Readers == {"A", "B"}
Capacity == 3
X == 4
Unused == -2
Aborted == -1
Open == 0
Page(i) == (i - 1) \div Capacity
Slot(i) == (i - 1) % Capacity

\* The logical oracle uses row identities, never heap addresses.
VARIABLES committed, readers, heap, applied, outcome
vars == <<committed, readers, heap, applied, outcome>>

Empty == [phase |-> "idle", generation |-> 0, hadOne |-> FALSE,
          sawOpen |-> FALSE,
          expected |-> {}, frontier |-> 0, pages |-> 0,
          bounds |-> [p \in 0..1 |-> Capacity]]
Init ==
    /\ committed = {0}
    /\ readers = [r \in Readers |-> Empty]
    /\ heap = <<0>>
    /\ applied = 0
    /\ outcome = Unused

Pinned(r) == readers[r].phase = "pinned"

Begin(r) ==
    /\ readers[r].phase = "idle"
    /\ readers' = [readers EXCEPT ![r].phase = "begun", ![r].hadOne = (1 \in committed)]
    /\ UNCHANGED <<committed, heap, applied, outcome>>

FirstQuery(r) ==
    /\ readers[r].phase = "begun"
    /\ readers' = [readers EXCEPT ![r].phase = "pinned",
                                  ![r].expected = committed,
                                  ![r].sawOpen = (outcome = Open),
                                  ![r].frontier = applied,
                                  ![r].pages = Page(Len(heap)) + 1]
    /\ UNCHANGED <<committed, heap, applied, outcome>>

Record(pin, p, s) ==
    IF pin.phase = "pinned" /\ p < pin.pages
       /\ (Fault = "latest" \/ s < pin.bounds[p])
    THEN [pin EXCEPT !.bounds[p] = s]
    ELSE pin

Auto ==
    LET i == Len(heap) + 1
        id == Cardinality(committed \ {X})
    IN  /\ id <= 3
        /\ committed' = committed \cup {id}
        /\ heap' = Append(heap, id)
        /\ readers' = [r \in Readers |-> Record(readers[r], Page(i), Slot(i))]
        /\ applied' = applied + 1
        /\ UNCHANGED outcome

\* Only A's first transaction may write. The writer ID is never reused.
Own(r) == r = "A" /\ readers[r].generation = 0
Insert ==
    /\ Pinned("A") /\ Own("A") /\ outcome = Unused
    /\ outcome' = Open
    /\ heap' = Append(heap, X)
    /\ applied' = applied + 1
    /\ readers' = [readers EXCEPT !["A"].expected = @ \cup {X}]
    /\ UNCHANGED committed

Release(r, publish) ==
    LET writer == Own(r) /\ outcome = Open
    IN  /\ Pinned(r) /\ readers[r].generation = 0
        /\ (publish => writer)
        /\ UNCHANGED heap
        /\ committed' = IF publish THEN committed \cup {X} ELSE committed
        /\ applied' = IF writer THEN applied + 1 ELSE applied
        /\ outcome' = IF writer THEN (IF publish THEN applied + 1 ELSE Aborted)
                      ELSE outcome
        /\ readers' = [readers EXCEPT ![r] = [Empty EXCEPT !.generation = 1]]

Next ==
    \/ Auto \/ Insert
    \/ \E r \in Readers : Begin(r) \/ FirstQuery(r) \/ Release(r, TRUE) \/ Release(r, FALSE)
    \/ UNCHANGED vars

Includes(pin, i) ==
    /\ Page(i) < pin.pages
    /\ LET end == pin.bounds[Page(i)]
       IN IF Fault = "inclusive" THEN Slot(i) <= end ELSE Slot(i) < end

Visible(r, i) ==
    IF heap[i] = X
    THEN Own(r) \/ (outcome \in 1..applied /\ outcome <= readers[r].frontier)
    ELSE Includes(readers[r], i)

Read(r) == {heap[i] : i \in {j \in DOMAIN heap : Visible(r, j)}}
Visibility == \A r \in Readers : Pinned(r) => Read(r) = readers[r].expected

NoDelayedPin == ~(Pinned("A") /\ ~readers["A"].hadOne /\ 1 \in Read("A"))
NoStagger == ~(Pinned("A") /\ Pinned("B") /\ readers["A"].bounds[0] = 1
               /\ readers["B"].bounds[0] = 2)
NoGrowth == ~(Pinned("B") /\ readers["B"].pages = 1
              /\ 3 \in committed /\ 3 \notin Read("B"))
NoOwn == ~(Pinned("B") /\ outcome = Open /\ X \in Read("A") /\ X \notin Read("B"))
NoOwnGrowth == ~(outcome = Open /\ readers["A"].pages = 1
                 /\ heap[Len(heap)] = X /\ Len(heap) > Capacity /\ X \in Read("A"))
NoLateCommit == ~(Pinned("B") /\ readers["B"].sawOpen /\ X \in committed /\ X \notin Read("B"))
NoAbort == ~(Pinned("A") /\ outcome = Aborted /\ X \notin Read("A"))
NoReacquire == ~(Pinned("A") /\ readers["A"].generation = 1 /\ X \in Read("A"))
=============================================================================
