---- MODULE Parts ----
(* tools/parts.py starts the parts of a check. How many may run at a time is worked out again whenever one ends, from what was measured up to then,
   so it can be any number from one up (spec/Checks.lean says which). Each part runs once, also when that number falls below what is running. *)
EXTENDS Naturals, FiniteSets
CONSTANTS Parts, Most
VARIABLES waiting, running, done, may

vars == <<waiting, running, done, may>>
Init == waiting = Parts /\ running = {} /\ done = {} /\ may = 1
Start(p) == /\ p \in waiting /\ Cardinality(running) < may
            /\ waiting' = waiting \ {p} /\ running' = running \cup {p} /\ UNCHANGED <<done, may>>
(* One that fails ends too, and so does one that takes too long: an alarm stops it. *)
End(p) == /\ p \in running
          /\ running' = running \ {p} /\ done' = done \cup {p} /\ may' \in 1..Most /\ UNCHANGED waiting
Next == (\E p \in Parts : Start(p) \/ End(p)) \/ (done = Parts /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

Once == /\ waiting \cup running \cup done = Parts
        /\ waiting \cap running = {} /\ waiting \cap done = {} /\ running \cap done = {}
NeverMore == Cardinality(running) <= Most
AllDone == <>(done = Parts)
====
