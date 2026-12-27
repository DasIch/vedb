# ADR 006: Membership and fencing

Status: Accepted · Area: Availability

## Question

How are switchovers and replacement safe?

## Recommendation and rationale

Catch up learners before promotion, use joint consensus for voting changes, and transfer leadership only to a caught-up voter after draining writes. Every write including internal jobs goes through consensus; no side-channel page edits.

## Kubernetes deployment

Use a StatefulSet with one persistent volume per replica, parallel pod startup and a headless peer Service that publishes addresses before SQL readiness. Spread voters across failure domains. Persist member identity with the data; a replacement with an empty volume joins as a learner. Remove a departing voter through Raft before scaling down.

Route clients through a stable read-write Service targeting the elected leader. Kubernetes supplies discovery and routing; Raft membership and elections confer voting and write authority. Test delayed endpoint updates and existing connections to the former leader during transfer.

## Alternatives considered

DNS promotion cannot fence; replacing multiple voters independently can destroy quorum intersection.

## Review gate

Simulate old leader resumption, interrupted replacement and loss of majority: writes must stop.

## References

- <https://raft.github.io/raft.pdf>
- <https://etcd.io/docs/v3.5/learning/api_guarantees/>
