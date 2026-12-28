------------------------------ MODULE Commit ------------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault

Voters == {"A", "B", "C"}
Entry(t, op) == [term |-> t, id |-> op]
Base == <<Entry(1,"one"), Entry(1,"two")>>
Write == Entry(1,"commit")
Request == [entry |-> Write, target |-> 3]
Bag(rows) == [x \in {1,2,42} |-> Cardinality({i \in DOMAIN rows : rows[i] = x})]
Before == <<42>>
After == <<42,1,2>>
Empty == [pos |-> 0, staged |-> <<>>, rows |-> Before]

VARIABLES term, disk, buf, wire, history, known, core, isolated,
          pending, client, scenario, down, reads
raft == <<term,disk,buf,wire,history,known>>
session == <<pending,client,scenario>>
vars == <<raft,core,isolated,session,down,reads>>

Leader == IF term = 1 THEN "A" ELSE "B"
Peer == IF term = 1 THEN "B" ELSE "C"
Prefix(x,y) == Len(x) <= Len(y) /\ x = SubSeq(y,1,Len(x))
Last(x) == x[Len(x)]
NoRequest == [entry |-> Entry(0,"none"), target |-> 0]

Init ==
    /\ term = 1 /\ history = Base /\ known = 2
    /\ disk = [v \in Voters |-> Base]
    /\ buf = [v \in Voters |-> <<>>]
    /\ core = [v \in Voters |-> IF v = "A"
              THEN [Empty EXCEPT !.pos = 2, !.staged = <<1,2>>] ELSE Empty]
    /\ wire = "idle" /\ isolated = FALSE /\ down = {}
    /\ pending = NoRequest /\ client = "open" /\ scenario = "none"
    /\ reads = <<>>

Isolate ==
    /\ client # "success"
    /\ term = 1 /\ ~isolated /\ isolated' = TRUE
    /\ UNCHANGED <<raft,core,session,down,reads>>

Propose ==
    /\ term = 1 /\ client = "open"
    /\ pending' = Request /\ client' = "waiting"
    /\ buf' = [buf EXCEPT !["A"] = Append(disk["A"], Write)]
    /\ UNCHANGED <<term,disk,wire,history,known,core,isolated,scenario,down,reads>>

FlushLeader ==
    /\ Leader \notin down /\ buf[Leader] # <<>>
    /\ disk' = [disk EXCEPT ![Leader] = buf[Leader]]
    /\ buf' = [buf EXCEPT ![Leader] = <<>>]
    /\ UNCHANGED <<term,wire,history,known,core,isolated,session,down,reads>>

Linked == Leader \notin down /\ (term # 1 \/ ~isolated)
Send ==
    /\ Linked /\ wire = "idle" /\ buf[Peer] = <<>>
    /\ Len(disk[Leader]) > known /\ Last(disk[Leader]).term = term
    /\ wire' = "append"
    /\ UNCHANGED <<term,disk,buf,history,known,core,isolated,session,down,reads>>

Drop ==
    /\ wire # "idle" /\ wire' = "idle"
    /\ UNCHANGED <<term,disk,buf,history,known,core,isolated,session,down,reads>>

Receive ==
    /\ Linked /\ wire = "append" /\ wire' = "idle"
    /\ buf' = [buf EXCEPT ![Peer] = disk[Leader]]
    /\ UNCHANGED <<term,disk,history,known,core,isolated,session,down,reads>>

\* The second durable copy commits the current-term entry. Its response
\* can still be lost. An already received batch can flush in isolation.
FlushPeer ==
    /\ buf[Peer] # <<>> /\ Last(buf[Peer]).term = term
    /\ disk' = [disk EXCEPT ![Peer] = buf[Peer]]
    /\ history' = buf[Peer] /\ wire' = "ack"
    /\ buf' = [buf EXCEPT ![Peer] = <<>>]
    /\ UNCHANGED <<term,known,core,isolated,session,down,reads>>

Learn ==
    /\ Linked /\ wire = "ack" /\ wire' = "idle"
    /\ known' = Len(disk[Leader])
    /\ UNCHANGED <<term,disk,buf,history,core,isolated,session,down,reads>>

Replay(c, op) ==
    LET next == [c EXCEPT !.pos = @ + 1] IN
    CASE op = "one" -> [next EXCEPT !.staged = Append(@,1)]
      [] op = "two" -> [next EXCEPT !.staged = Append(@,2)]
      [] op = "abort" -> [next EXCEPT !.staged = <<>>]
      [] op = "commit" ->
          [next EXCEPT !.rows = @ \o (IF Fault = "partial" THEN <<1>> ELSE c.staged),
                       !.staged = <<>>]
      [] OTHER -> next

Apply(v) ==
    /\ (client # "success" \/ term > 1)
    /\ v \notin down
    /\ core[v].pos < (IF v = Leader THEN known ELSE Len(history))
    /\ core[v].pos < Len(disk[v])
    /\ LET i == core[v].pos + 1 IN
       /\ disk[v][i] = history[i]
       /\ core' = [core EXCEPT ![v] = Replay(@,disk[v][i].id)]
    /\ UNCHANGED <<raft,isolated,session,down,reads>>

Deliver ==
    /\ client = "waiting" /\ pending # NoRequest
    /\ term = pending.entry.term
    /\ core["A"].pos >= pending.target \/ Fault = "early"
    /\ client' = "success" /\ pending' = NoRequest
    /\ UNCHANGED <<raft,core,isolated,scenario,down,reads>>

Disconnect ==
    /\ term = 1 /\ client = "waiting" /\ Len(history) < pending.target
    /\ client' = "gone" /\ scenario' = "uncertain"
    /\ UNCHANGED <<raft,core,isolated,pending,down,reads>>

\* Elect B with C. B has at least C's log. Discard unflushed batches
\* and outstanding messages at the epoch boundary.
Elect(crash) ==
    /\ term = 1 /\ Prefix(history,disk["B"])
    /\ crash \/ (isolated /\ client = "waiting" /\ disk["A"] = Append(Base,Write))
    /\ term' = 2 /\ known' = 2 /\ isolated' = TRUE /\ wire' = "idle"
    /\ buf' = [v \in Voters |-> IF v = "B" THEN
                 Append(disk[v],Entry(2,"barrier")) ELSE <<>>]
    /\ down' = IF crash THEN {"A"} ELSE {}
    /\ core' = IF crash THEN [core EXCEPT !["A"] = Empty] ELSE core
    /\ pending' = IF crash THEN NoRequest ELSE pending
    /\ client' = IF crash /\ client # "success" THEN "gone" ELSE client
    /\ scenario' = CASE ~crash -> "stale"
                     [] client = "open" -> "open"
                     [] client = "success" ->
                          IF core["B"].pos < Request.target THEN "delayed" ELSE "acknowledged"
                     [] client = "gone" -> scenario
                     [] crash /\ client = "waiting" /\ core["A"].pos = Request.target -> "lost"
                     [] OTHER -> "interrupted"
    /\ UNCHANGED <<disk,history,reads>>

Heal ==
    /\ term = 2 /\ isolated /\ isolated' = FALSE /\ down' = {}
    /\ UNCHANGED <<raft,core,session,reads>>

\* One catch-up batch from B after it knows the prefix is committed.
CatchUp ==
    /\ term = 2 /\ ~isolated /\ known = Len(history)
    /\ Last(history).term = term /\ disk["A"] # history
    /\ disk' = [disk EXCEPT !["A"] = history]
    /\ UNCHANGED <<term,buf,wire,history,known,core,isolated,session,down,reads>>

Ready ==
    /\ term > 1 /\ "B" \notin down /\ buf["B"] = <<>>
    /\ core["B"].pos = Len(disk["B"]) /\ Last(disk["B"]).term = term

Cleanup ==
    /\ Ready /\ core["B"].staged # <<>>
    /\ buf' = [buf EXCEPT !["B"] = Append(disk["B"],Entry(term,"abort"))]
    /\ UNCHANGED <<term,disk,wire,history,known,core,isolated,session,down,reads>>

Read ==
    /\ Ready /\ core["B"].staged = <<>> /\ Len(reads) = term - 2
    /\ ~isolated /\ (core["A"].pos = Len(history) \/ term = 3)
    /\ reads' = Append(reads,Bag(core["B"].rows))
    /\ UNCHANGED <<raft,core,isolated,session,down>>

CrashB ==
    /\ term = 2 /\ Len(reads) = 1 /\ down = {}
    /\ down' = {"B"} /\ core' = [core EXCEPT !["B"] = Empty]
    /\ known' = 0
    /\ UNCHANGED <<term,disk,buf,wire,history,isolated,session,reads>>

RestartB ==
    /\ down = {"B"} /\ down' = {} /\ term' = 3
    /\ buf' = [buf EXCEPT !["B"] = Append(disk["B"],Entry(3,"barrier"))]
    /\ UNCHANGED <<disk,wire,history,known,core,isolated,session,reads>>

Next ==
    \/ Isolate \/ Propose \/ FlushLeader \/ Send \/ Drop \/ Receive
    \/ FlushPeer \/ Learn \/ (\E v \in Voters : Apply(v))
    \/ Deliver \/ Disconnect \/ Elect(FALSE) \/ Elect(TRUE)
    \/ Heal \/ CatchUp \/ Cleanup \/ Read \/ CrashB \/ RestartB
    \/ (Len(reads) = 2 /\ UNCHANGED vars)

Quorum ==
    /\ Prefix(history,disk[Leader])
    /\ \E v \in Voters \ {Leader} : Prefix(history,disk[v])
Applied ==
    \A v \in Voters :
       /\ core[v].pos <= Len(history)
       /\ Prefix(SubSeq(history,1,core[v].pos),disk[v])
Committed == Len(history) >= Request.target /\ history[Request.target] = Request.entry
Success == client = "success" => Committed
Delivery ==
    (client # "success" /\ client' = "success") =>
       /\ pending = Request /\ term = Request.entry.term
       /\ core["A"].pos >= Request.target
       /\ disk["A"][Request.target] = Request.entry
       /\ Committed
       /\ known >= Request.target
NoFreshCommit ==
    (term = 1 /\ isolated /\ buf["B"] = <<>> /\ term' = 1)
        => history' = history
FreshRead ==
    reads' # reads =>
       /\ core["B"].staged = <<>>
       /\ core["B"].pos = Len(history)
       /\ Last(history).term = term
Safety == [][Delivery /\ NoFreshCommit /\ FreshRead /\ Prefix(history,history')]_vars

Visibility ==
    \A v \in Voters :
       Bag(core[v].rows) = IF Committed /\ core[v].pos >= Request.target THEN Bag(After) ELSE Bag(Before)
Stable ==
    \A i \in DOMAIN reads :
       /\ reads[i] = reads[1]
       /\ reads[i] = IF Committed THEN Bag(After) ELSE Bag(Before)
       /\ scenario \in {"acknowledged","delayed","lost"} => reads[i] = Bag(After)
       /\ scenario = "open" => reads[i] = Bag(Before)

\* Negated reachability checks. Only enabled by the witness runner.
Missing(kind,rows) == ~(scenario = kind /\ reads = <<Bag(rows),Bag(rows)>>)
NoOpen == Missing("open",Before)
NoDiscard == Missing("uncertain",Before)
NoSurvive == Missing("uncertain",After)
NoLost == Missing("lost",After)
NoDelayed == Missing("delayed",After)
NoReplacement ==
    ~(scenario = "stale" /\ pending = Request /\ core["A"].pos >= Request.target
      /\ disk["A"][Request.target] # Request.entry)
NoIsolatedProposal ==
    ~(isolated /\ term = 1 /\ disk["A"] = Append(Base,Write)
      /\ disk["B"] = Base /\ buf["B"] = <<>> /\ wire = "idle")
=============================================================================
