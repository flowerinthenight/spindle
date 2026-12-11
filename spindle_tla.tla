--------------------------- MODULE spindle_tla ---------------------------
EXTENDS Integers, FiniteSets

CONSTANTS
    Nodes,      \* The set of worker nodes/pods competing for the lock
    Duration    \* The lease duration before a lock is considered expired

VARIABLES
    db_token,        \* The current token (commit timestamp) in Spanner; 0 = row absent
    db_owner,        \* The current lock holder id in Spanner; 0 = no holder
    node_token,      \* The token locally held by each node; 0 = none
    node_is_leader,  \* Whether each node currently believes it holds leadership
    now              \* Logical global clock representing Spanner's TrueTime

vars == <<db_token, db_owner, node_token, node_is_leader, now>>

\* A node is an active (unexpired) leader if it believes it is leader and
\* its last committed token is still within the lease duration.
ActiveLeader(n) ==
    node_is_leader[n] /\ node_token[n] > 0 /\ now - node_token[n] < Duration

\* Initial State: Database row is absent, time starts at 1.
Init ==
    /\ db_token = 0
    /\ db_owner = 0
    /\ node_token = [n \in Nodes |-> 0]
    /\ node_is_leader = [n \in Nodes |-> FALSE]
    /\ now = 1

\* Simulate the passage of time.
AdvanceTime ==
    /\ now' = now + 1
    /\ UNCHANGED <<db_token, db_owner, node_token, node_is_leader>>

\* Initial Acquisition: A node acquires the lock when the row does not exist.
\* Maps to: InsertOrUpdate with commit timestamp inside a ReadWrite transaction
\*          when SELECT returns no row.
AttemptInitialLock(n) ==
    /\ ~node_is_leader[n]
    /\ db_token = 0
    /\ db_token' = now
    /\ db_owner' = n
    /\ node_token' = [node_token EXCEPT ![n] = now]
    /\ node_is_leader' = [node_is_leader EXCEPT ![n] = TRUE]
    /\ now' = now + 1

\* Heartbeat: The active leader advances the token with a CAS update.
\* Maps to: UPDATE table SET token = PENDING_COMMIT_TIMESTAMP()
\*          WHERE name = @name AND token = @oldToken AND owner = @owner
Heartbeat(n) ==
    /\ node_is_leader[n]
    /\ node_token[n] > 0
    /\ db_token = node_token[n]   \* CAS: token must match
    /\ db_owner = n               \* CAS: owner must match
    /\ db_token' = now
    /\ db_owner' = n
    /\ node_token' = [node_token EXCEPT ![n] = now]
    /\ UNCHANGED node_is_leader
    /\ now' = now + 1

\* Heartbeat Superseded: A leader whose row was deleted or superseded observes
\* 0 updated rows (token superseded) and drops leadership immediately.
HeartbeatSuperseded(n) ==
    /\ node_is_leader[n]
    /\ (db_token # node_token[n] \/ db_owner # n)
    /\ node_token' = [node_token EXCEPT ![n] = 0]
    /\ node_is_leader' = [node_is_leader EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<db_token, db_owner, now>>

\* Local Lease Expiry Step-Down: A leader fails to renew before its local
\* safe window expires and drops leadership.
LeaseExpiredStepDown(n) ==
    /\ node_is_leader[n]
    /\ node_token[n] > 0
    /\ now - node_token[n] >= Duration
    /\ node_token' = [node_token EXCEPT ![n] = 0]
    /\ node_is_leader' = [node_is_leader EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<db_token, db_owner, now>>

\* Takeover: A node notices the lock has expired (or re-acquires its own row)
\* and takes over atomically inside a ReadWrite transaction.
\* Maps to: InsertOrUpdate when owner = id OR CURRENT_TIMESTAMP() - token >= Duration.
AttemptTakeover(n) ==
    /\ ~node_is_leader[n]
    /\ db_token > 0
    /\ (db_owner = n \/ now - db_token >= Duration)
    /\ db_token' = now
    /\ db_owner' = n
    /\ node_token' = [node_token EXCEPT ![n] = now]
    /\ node_is_leader' = [node_is_leader EXCEPT ![n] = TRUE]
    /\ now' = now + 1

\* Release: The leader gracefully releases the lock on cancellation by deleting
\* the row with a CAS predicate.
\* Maps to: DELETE FROM table WHERE name = @name AND token = @oldToken AND owner = @owner
Release(n) ==
    /\ node_is_leader[n]
    /\ node_token[n] > 0
    /\ db_token = node_token[n]
    /\ db_owner = n
    /\ db_token' = 0
    /\ db_owner' = 0
    /\ node_token' = [node_token EXCEPT ![n] = 0]
    /\ node_is_leader' = [node_is_leader EXCEPT ![n] = FALSE]
    /\ now' = now + 1

\* Define the possible state transitions.
Next ==
    \/ AdvanceTime
    \/ \E n \in Nodes : AttemptInitialLock(n)
    \/ \E n \in Nodes : Heartbeat(n)
    \/ \E n \in Nodes : HeartbeatSuperseded(n)
    \/ \E n \in Nodes : LeaseExpiredStepDown(n)
    \/ \E n \in Nodes : AttemptTakeover(n)
    \/ \E n \in Nodes : Release(n)

-----------------------------------------------------------------------------
\* INVARIANTS

\* 1. Unique Fencing Tokens
\* Spindle never assigns the same token to two different nodes.
UniqueTokens ==
    \A n1, n2 \in Nodes :
        (n1 # n2 /\ node_token[n1] > 0 /\ node_token[n2] > 0)
        => node_token[n1] # node_token[n2]

\* 2. Single Global Leader Authority
\* At any point in time, the database token matches at most ONE node's token.
AtMostOneDBLeader ==
    \A n1, n2 \in Nodes :
        (n1 # n2 /\ node_token[n1] > 0 /\ node_token[n2] > 0)
        => ~(db_token = node_token[n1] /\ db_token = node_token[n2])

\* 3. Mutual Exclusion of Active Leases
\* At any point in time, at most ONE node holds an unexpired leadership lease.
AtMostOneActiveLeader ==
    \A n1, n2 \in Nodes :
        (ActiveLeader(n1) /\ ActiveLeader(n2)) => n1 = n2

\* 4. Token Monotonicity
\* Whenever the lock row exists in Spanner, its token is always greater than or
\* equal to every locally held node token. This prevents older, paused nodes
\* from overwriting the future.
ValidDBToken ==
    \A n \in Nodes :
        (db_token > 0 /\ node_token[n] > 0) => db_token >= node_token[n]

\* 5. Database Owner Consistency
\* Whenever a node's local token matches the database token, that node is the
\* recorded database owner.
DBOwnerConsistency ==
    \A n \in Nodes :
        (db_token > 0 /\ node_token[n] = db_token) => db_owner = n

-----------------------------------------------------------------------------
\* TLC Model Checking Constraints
\* Limits the infinite state space of 'now' so the TLC checker can finish.
MaxTime == now <= 15

=============================================================================
