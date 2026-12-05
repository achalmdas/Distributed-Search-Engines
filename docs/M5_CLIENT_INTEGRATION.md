# Milestone 5 — Client integration contract (transactions and fault tolerance)

**Scope:** `client/client.py` and `tests/test_client_m5.py` only. The client sends transactions, classifies and displays their outcomes, retries safely, and *observes* failover and recovery. It does **not** implement commit/abort, deduplication, replica failover, fault detection or catch-up. Those are gateway/backend work. Do not claim the Milestone 5 server behavior is complete until the team's gateway and coordinator implement this contract and the integrated demos pass.

## Status

| Piece | State |
|---|---|
| Client code and 27 client unit tests | Done. `tests/test_client_m5.py` passes; M2 (9) and M4 (14) client tests still pass |
| Gateway route for `txn_update`, commit/abort, `txn_id` dedup | Server-side integration (see below) |
| Search failover to a replica, `served_by` and `degraded` | Server-side integration (see below) |
| `tests/test_p2p.py` section 4b | Test setup update (see below). Since M4 added the distributed lock to updates, this section needs the index shards running |

Against the current Milestone 4 gateway, `--txn` prints `REJECTED ... This gateway does not support 'txn_update' yet`, and `--demo-failover` fails its `results_match_baseline` and `replica_served_failed_partition` checks. That is the expected, honest result until the server side is merged.

## Wire contract

All messages stay one newline-terminated UTF-8 JSON object. Every existing request and reply keeps its current shape; only new optional fields are added.

### Transaction request (client -> gateway)

```json
{"request_id": "<uuid, new for every attempt>",
 "msg_type": "txn_update",
 "txn_id": "txn-<uuid, chosen by the client, SAME on every retry>",
 "doc": {"doc_id": 16, "title": "Raft", "body": "Leader election and log replication"},
 "sender_id": "client-...", "lamport_ts": 7}
```

### Transaction reply (gateway -> client)

```json
{"request_id": "<same as request>", "msg_type": "txn_result", "txn_id": "<same as request>",
 "outcome": "committed",
 "update_id": 5,
 "duplicate": false,
 "votes": {"8001": "yes", "8002": "yes", "8003": "yes", "8011": "yes", "8012": "yes", "8013": "yes"},
 "shards": {"8001": {"status": "ack", "digest": "..", "doc_count": 5}, "...": {}},
 "replicas": {"8011": {"status": "ack", "digest": "..", "doc_count": 16}, "...": {}},
 "in_sync": true,
 "sender_id": "gateway-8000", "lamport_ts": 19}
```

Aborted:

```json
{"request_id": "..", "msg_type": "txn_result", "txn_id": "..", "outcome": "aborted",
 "reason": "members not ready: 8002", "duplicate": false,
 "votes": {"8001": "yes", "8002": "no", "...": "yes"}}
```

Rules the client relies on:

1. `update_id` is present (integer >= 1) only when `outcome` is `committed`.
2. `shards` / `replicas` / `in_sync` use the same shape as today's `update_result`.
3. **Deduplication:** the gateway stores `txn_id -> reply`. A request with a `txn_id` it has already decided returns the stored reply with `duplicate: true` and the original `update_id`; nothing is applied again. This is what makes client retries safe. Reusing `request_id` is not enough, because the gateway never deduplicated on it.
4. Errors returned *before any change* keep today's form, `{"error": .., "error_type": ..}`, with `error_type` one of `invalid_request`, `invalid_json`, `lock_unavailable`. The client reports these as REJECTED (definitely not applied). Any other error type is reported as UNCERTAIN, because it could have happened mid-commit.

### Proposed commit rule (open for team discussion)

1. Acquire the distributed lock (unchanged from M4).
2. **Prepare:** ask all 6 members for `status`. A member that answers but is behind is first sent its missed updates (the existing replay in `_send_to_member`), then asked again. Each member votes `yes` only if it answers and its `next_update_id` equals the gateway's next id.
3. **Commit** if all 6 vote yes: assign `update_id` and run the existing multicast.
4. **Abort** otherwise: send no `index_update` at all, so nothing needs rolling back.
5. Store the reply under `txn_id`, release the lock.

This makes writes all-or-nothing (consistency is chosen over write availability) while searches stay available through replica failover. A member that crashes *after* voting yes but before acking is reported as committed with `in_sync: false` and repaired by replay. State this in the report as a limitation, together with: the `txn_id` table is in memory and is lost if the gateway restarts.

If the team prefers a quorum rule (for example commit with 2 of 3 replicas), the client does not change; only `--demo-failover`'s printed expectation does (a commit during the failure is also accepted as a definite outcome).

### Search reply (additive fields)

```json
{"request_id": "..", "results": [..],
 "served_by": {"0": "index-8001", "1": "replica-8011", "2": "index-8003"},
 "degraded": false}
```

- Partition `k` is `doc_id % 3`, the same rule the shards use.
- When shard `800(k+1)` does not answer, the gateway asks a full replica (8011, then 8012, then 8013) and keeps **only** results with `doc_id % 3 == k`, so no document is counted twice.
- `served_by[k]` names whoever answered partition `k`. Names starting with `replica-` are shown as failover by the client.
- `degraded: true` means some partition had neither a shard nor a replica; results may be incomplete.
- Older replies without these fields display exactly as before.

### Client-only outcomes (never sent by the gateway)

| Outcome | Meaning | Retried? |
|---|---|---|
| `COMMITTED` | gateway said `committed` with a valid `update_id` | no |
| `ABORTED` | gateway said `aborted`; nothing applied | no (send a NEW transaction) |
| `REJECTED` | gateway refused before any change (`invalid_request`, `invalid_json`, `lock_unavailable`) | no |
| `UNCERTAIN` | request was sent, then the reply was lost, timed out or was invalid; it MAY have committed | yes, same `txn_id` |
| `NOT_SENT` | connection refused; the gateway never saw it | yes, same `txn_id` |
| `INVALID` | a reply arrived but broke the contract (wrong `txn_id`, missing `update_id`) | no |

If an earlier attempt was UNCERTAIN and a later attempt is REJECTED or NOT_SENT, the final outcome stays UNCERTAIN: the first attempt may still have committed.

## Commands (repository root)

Windows uses `python`, macOS/Linux use `python3`.

Client unit tests (no services needed, no ports used except random local ones):

```bat
python tests\test_client_m2.py
python tests\test_client_m4.py
python tests\test_client_m5.py
```

With all services running (`scripts\run_all.bat`), in a second terminal:

```bat
python client\client.py --txn 16 "Raft" "Leader election and log replication" --evidence-file logs\m5_txn_evidence.json
python client\client.py --search "load balancing"
python client\client.py --demo-failover "load balancing" --evidence-file logs\m5_failover_evidence.json
```

When `--demo-failover` says "Now stop ONE index shard", close the **shard 8002** window (or press Ctrl+C in it). Leave it stopped, then run:

```bat
python client\client.py --demo-recovery 16 --evidence-file logs\m5_recovery_evidence.json
```

When it prints `python index_node/index_node.py 8002`, run that command in a new window from the repository root.

To learn the outcome of an UNCERTAIN transaction, rerun with the printed id:

```bat
python client\client.py --txn 16 "Raft" "Leader election and log replication" --txn-id txn-<printed id>
```

Exit codes for `--txn`: 0 committed, 2 definitely not applied (aborted, rejected, not sent), 3 uncertain, 1 invalid reply or bad input.

Other new options: `--retries N` (default 2), `--timeout SECONDS` (default 30, above the gateway's 20 s lock wait), `--wait SECONDS` for the demos (defaults 60 and 90), `--demo-doc-id` (default 16). The interactive menu adds options 10-12; option 9 is still Exit.

## What each demo proves

`--demo-failover QUERY` checks, from replies it actually receives:

- `baseline_all_members_up`, `baseline_search_ok`
- `fault_detected`: gateway status reports a member `down`
- `search_available_during_failure`, `results_match_baseline`: same doc ids as before the failure
- `replica_served_failed_partition`, `gateway_reports_not_degraded`: from `served_by` / `degraded`
- `txn_outcome_definite`: a transaction during the failure gets COMMITTED or ABORTED, not silence
- if ABORTED, `aborted_txn_left_no_trace`: a unique word from the aborted body is not searchable and live replica digests are unchanged; if COMMITTED, `committed_txn_is_searchable`

`--demo-recovery DOC_ID` checks:

- `failure_present_at_start`, `all_members_up_again` (and records which members were still behind)
- `txn_committed_after_recovery`, `txn_all_members_in_sync`
- `retry_returns_same_update_id`: resending the same `txn_id` returns `duplicate: true` and the same `update_id`
- `committed_doc_searchable`, `final_all_in_sync`

The client never kills or restarts a process; a person does, as in the M4 leader observer.

## Server-side integration needed

These are the pieces the client connects to. Each fits naturally into the part of the system that already handles it, and the details are open to whatever works best for the team.

1. **Gateway routing and search failover** (`gateway/gateway.py`): route `msg_type == "txn_update"` to the coordinator alongside `update` and `status`. In `query_all_index_nodes`, when a shard does not answer, read its partition from a full replica, keep only `doc_id % 3 == k`, and include `served_by` / `degraded` in the reply.
2. **Coordinator transaction handling** (`gateway/coordinator.py`): add the prepare / commit-or-abort step and the `txn_id` table described above, keeping the existing `update` path as it is for the M2-M4 tests.
3. **Tests and README** (`tests/test_p2p.py`, `README.md`, `tests/test_cases.md`): start shards 8001-8003 in `test_p2p.py` section 4b so updates can get the lock, and list the three M5 client commands.

To check the client end to end, I tried a rough version of items 1 and 2 locally. It's available as a starting point if it's useful, but it's only a sketch; whoever works on those files should feel free to take a different approach.

## Evidence

Collect `logs/m5_*_evidence.json` only from the team's real integrated system, together with `logs/gateway.log` lines for the failover and the commit/abort decision. Do not present the example JSON in this file as measured output.
