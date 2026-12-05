# Milestone 5 — Client contribution and evidence guide

**Component / owner:** Client (User / Request Side), John Marquez, `client/client.py`
**Assignment:** CECS 327, Milestone 5: Final Distributed System (replication, transactions, fault tolerance)
**Purpose:** Give the user a transaction operation with clear outcomes and safe retries, and demonstrate the system's failover and recovery from the client side with recorded evidence.

## Work implemented in the client

| Feature | Where in `client/client.py` | What it does | Limitations |
|---|---|---|---|
| Lost reply vs refused connection | `exchange_message(..., report_failure=True, timeout=None)`, `client_failure()` | Returns `not_sent` if the connection failed before sending, `uncertain` if the request was sent and no valid reply came back. Default behavior (return `None`) is unchanged for M1-M4 callers | A client cannot know whether an UNCERTAIN request committed; only the gateway can say |
| Transaction request | `new_txn_id()`, `build_txn_request()`, `send_transaction()` | Sends `msg_type: txn_update` with a client-chosen `txn_id` and a fresh `request_id` per attempt, plus the M4 `sender_id` / `lamport_ts` | Requires the gateway to support `txn_update` |
| Outcome classification | `classify_txn()` | COMMITTED, ABORTED, REJECTED, UNCERTAIN, NOT_SENT, INVALID. Never treats acks alone as a commit; rejects a reply whose `txn_id` does not match | Trusts the gateway's stated outcome |
| Safe retry | `run_transaction()` | Retries only UNCERTAIN / NOT_SENT, with the SAME `txn_id` and a growing back-off; a later rejection cannot turn an earlier lost reply into "failed" | Safe only because the gateway deduplicates by `txn_id` |
| Transaction display | `display_txn_result()`, `txn_exit_code()` | Shows outcome, update id, duplicate flag, reason, prepare votes, member acks; tells the user how to resume an UNCERTAIN transaction | |
| Failover display | `search_health()`, `display_search_health()` | Shows which node served each partition and marks replica failover; warns when `degraded` | Requires `served_by` / `degraded` from the gateway; older replies display as before |
| Fault and lag display | `status_summary()`, `display_status()` | Lists members that are down and members that are behind (missed updates) | Based on the gateway's status reply |
| Failover demo | `demo_failover()`, `--demo-failover QUERY` | Baseline search, waits for a person to stop a node, checks detection, identical results via a replica, and a definite transaction outcome that leaves no trace if aborted | A person stops the node; the client never kills processes |
| Recovery demo | `demo_recovery()`, `--demo-recovery DOC_ID` | Waits for the restarted node, commits a new transaction, retries the same `txn_id` to show deduplication, checks searchability and final sync | Requires the gateway to replay missed updates to the restarted node |
| Evidence | `write_evidence()` (reused from M4) | `--evidence-file` for `--txn`, `--demo-failover`, `--demo-recovery` saves the real replies and PASS/FAIL checks | Only valid when collected from the team's integrated system |
| Menu and CLI | `interactive_menu()`, `main()` | Menu options 10-12; options `--txn`, `--txn-id`, `--retries`, `--timeout`, `--wait`, `--demo-doc-id` | Option 9 is still Exit so existing instructions stay correct |
| Unit tests | `tests/test_client_m5.py` (27 tests) | Request format, invalid input, refused vs timed-out sockets, every outcome, retry rules, live TCP exchange with a fake gateway and Lamport clock, display, both demos (pass and fail cases), CLI options | Mock gateway; does not prove the server side |

## How to run and capture evidence (Windows)

Terminal 1, repository root:

```bat
scripts\run_all.bat
```

Terminal 2, repository root:

```bat
python tests\test_client_m2.py
python tests\test_client_m4.py
python tests\test_client_m5.py
python client\client.py --txn 16 "Raft" "Leader election and log replication" --evidence-file logs\m5_txn_evidence.json
python client\client.py --demo-failover "load balancing" --evidence-file logs\m5_failover_evidence.json
```

When asked, close the **shard 8002** window. Then:

```bat
python client\client.py --demo-recovery 16 --evidence-file logs\m5_recovery_evidence.json
```

When it prints `python index_node/index_node.py 8002`, open a new terminal at the repository root and run it.

Expected on the integrated system:

- `--txn`: `Outcome: COMMITTED`, six `status=ack` lines, `All members synchronized: YES`.
- `--demo-failover`: `Fault detected ... 8002`, both docs 10 and 14 returned, `partition 1: replica-8011  <- failover to a full replica`, then `Outcome: ABORTED`, `Reason: members not ready: 8002`, and every check PASS.
- `--demo-recovery`: `Behind (still missing updates): 8002`, `Outcome: COMMITTED`, then the retry shows `Duplicate: YES` with the same Update ID, and every check PASS.

Record the real values (txn ids, update ids, digests, detection time) for the report. Do not copy the examples above as measured results.

## Contribution report paragraph (edit after the integrated run)

> Developed the Milestone 5 client-side transaction interface and fault-tolerance demonstrations. Added a document transaction request with a client-generated transaction identifier, and classified every reply as committed, aborted, rejected, uncertain, not sent, or invalid, distinguishing a lost reply (the update may have committed) from a refused connection. Implemented safe retries that resend the same transaction identifier so that the gateway's deduplication prevents an update from being applied twice. Added client displays for replica failover, degraded searches, and members that are down or behind, and two demonstrations that record actual evidence: search failover with a transaction during a node failure, and recovery followed by a committed transaction and a duplicate retry. Wrote 27 client unit tests with a mock gateway while preserving all Milestone 1-4 client commands and tests. The server-side commit/abort, deduplication, and replica failover were implemented by the gateway and backend owners and verified together in the integrated run.

Change the last sentence to match what the team actually merged and verified.

## Commands to stage your portion only

```bat
git status
git checkout -b m5-client
git add client\client.py tests\test_client_m5.py docs\M5_CLIENT_INTEGRATION.md docs\M5_CLIENT_CONTRIBUTION.md
git diff --cached --stat
git commit -m "M5 client: transactions with safe retry, failover and recovery demos, tests"
git push -u origin m5-client
```

`logs/*.log` is ignored by `.gitignore`. Evidence JSON files under `logs/` are not ignored; add them in a separate commit only after a real integrated run.