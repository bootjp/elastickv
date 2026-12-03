-------------------------- MODULE VersionAdoption --------------------------
EXTENDS Naturals, Sequences

CONSTANT LegacyGC
Nodes == {1, 2}
Row(ts, epoch) == [ts |-> ts, value |-> ts, expiry |-> 1000, epoch |-> epoch]
Retirement(ceiling, epoch) == [ceiling |-> ceiling, epoch |-> epoch]
Entries == <<"retire", "return", "retire", "return">>

VARIABLES committed, replicas
vars == <<committed, replicas>>

Init ==
    /\ committed = 0
    /\ replicas = [n \in Nodes |-> [index |-> 0, counter |-> 1,
         rows |-> <<Row(20, 0), Row(10, 0)>>, retirements |-> <<>>,
         restarted |-> FALSE, replayed |-> FALSE]]

Retained(row, r) == row.ts > r.ceiling \/ row.epoch > r.epoch
Visible(s) == SelectSeq(s.rows, LAMBDA row:
    \A i \in DOMAIN s.retirements: Retained(row, s.retirements[i]))
VisibleHead(s) == IF Visible(s) = <<>> THEN <<>> ELSE <<Visible(s)[1]>>

ApplyEntry(s, kind) ==
    IF kind = "retire"
    THEN [s EXCEPT !.counter = @ + 1,
          !.retirements = Append(@, Retirement(20, s.counter + 1))]
    ELSE [s EXCEPT !.counter = @ + 1,
          !.rows = <<Row(20, s.counter + 1)>> \o SelectSeq(@, LAMBDA row: row.ts # 20)]

Commit == /\ committed < Len(Entries)
          /\ committed' = committed + 1
          /\ UNCHANGED replicas

Apply(n) ==
    LET s == replicas[n]
        i == s.index + 1
    IN /\ i <= committed
       /\ replicas' = [replicas EXCEPT ![n] = [ApplyEntry(s, Entries[i]) EXCEPT !.index = i]]
       /\ UNCHANGED committed

Compact(n) ==
    /\ replicas[n].index = 0
    /\ Len(replicas[n].rows) = 2
    /\ replicas' = [replicas EXCEPT ![n].rows = SubSeq(@, 1, 1)]
    /\ UNCHANGED committed

Reclaim(n, retirement) ==
    LET s == replicas[n]
        eligible == SelectSeq(s.rows, LAMBDA row:
            row.ts <= retirement.ceiling /\ (LegacyGC \/ row.epoch <= retirement.epoch))
    IN /\ eligible # <<>>
       /\ replicas' = [replicas EXCEPT ![n].rows = SelectSeq(@, LAMBDA row: row # eligible[1])]
       /\ UNCHANGED committed

Restart(n) ==
    /\ ~replicas[n].restarted
    /\ replicas' = [replicas EXCEPT ![n].restarted = TRUE]
    /\ UNCHANGED committed

Replay(n) ==
    /\ replicas[n].index > 0
    /\ ~replicas[n].replayed
    /\ replicas' = [replicas EXCEPT ![n].replayed = TRUE]
    /\ UNCHANGED committed

Next == Commit \/ \E n \in Nodes:
    Apply(n) \/ Compact(n) \/ Restart(n) \/ Replay(n) \/
    (\E i \in DOMAIN replicas[n].retirements: Reclaim(n, replicas[n].retirements[i]))

Spec == Init /\ [][Next]_vars

EqualIndexVisibleHead == \A a, b \in Nodes:
    replicas[a].index = replicas[b].index => VisibleHead(replicas[a]) = VisibleHead(replicas[b])

EpochBound == \A n \in Nodes:
    replicas[n].counter = replicas[n].index + 1 /\
    \A i \in DOMAIN replicas[n].rows: replicas[n].rows[i].epoch <= replicas[n].counter

ReturnedVersionPreserved == \A n \in Nodes:
    replicas[n].index \in {2, 4} => VisibleHead(replicas[n]) = <<Row(20, replicas[n].counter)>>

ReturnCompletionUnreachable == ~(\A n \in Nodes:
    replicas[n].index = 4 /\ replicas[n].restarted /\ replicas[n].replayed /\
    VisibleHead(replicas[n]) = <<Row(20, 5)>>)
=============================================================================
