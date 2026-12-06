# Distributed-Search-Engines

CECS 327 - Introduction to Networks and Distributed Computing

| Milestone | Topic | What it adds |
|-----------|-------|--------------|
| 1 | Architecture and models | Client, gateway and 3 index shards; search fans out to every shard and the results are merged |
| 2 | Communication | Request-reply over TCP, JSON marshalling, publish-subscribe broker, group communication to 3 shards + 3 replicas with total ordering |
| 3 | Peer-to-peer | A Chord-style ring of peers that stores the search index as a distributed hash table (lookup, join, leave, crash) |
| 4 | Coordination | Lamport clocks, Bully leader election among the index nodes, a centralized distributed lock around shared writes |
| 5 | Replication, transactions, fault tolerance | Two-phase-commit transactions, safe retries, a durable gateway log, search failover to replicas, recovery of crashed nodes |

## Project Overview

This is a small distributed search engine. A client talks to a gateway (port 8000). For a search, the gateway asks the three index shards at the same time, merges their matches and returns the top results; if a shard is down, a full replica answers for that shard's part. For a write, the gateway is the coordinator of a group of six members (3 shards and 3 replicas): it takes the distributed lock from the elected index-node leader, gives the write the next number in one total order, sends it to every member and checks that they all hold the same data. A Milestone 5 transaction uses two-phase commit with an owner + replica-quorum rule so writes can succeed while a non-critical member is down. The same documents are also kept in a peer-to-peer ring that can be searched without the gateway.

```text
                 +--------+          pub-sub topic index.updates
 client ------>  |gateway | -------> broker 9000 ------> shards + replicas
 (client.py)     |  8000  |
                 +--------+
                  |  |   \---- search / update / status ----> index shards 8001 8002 8003
                  |  |                                        (elect a leader, run the lock)
                  |  \-------- update / status / failover --> replicas 8011 8012 8013
                  |                                           (full copy of all documents)
                  \----------- p2p_search / p2p_ring -------> peer ring 9101-9104 (DHT)
```

## Required Software

- Python 3.10 or newer.
- A terminal. Windows uses `python`, macOS and Linux use `python3`.

## How to Install Dependencies

Nothing to install. The project only uses the Python standard library, so `requirements.txt` is empty.

```bash
python3 --version
```

A virtual environment (`python3 -m venv .venv`, then `source .venv/bin/activate`) is fine but not required.

## Go to the Project Folder First

Every command in this README must be run from the repository root, the folder named `Distributed-Search-Engines`:

```text
Windows (Command Prompt):  cd C:\Users\YourName\Distributed-Search-Engines
macOS or Linux:            cd ~/Distributed-Search-Engines
GitHub Codespaces:         cd /workspaces/Distributed-Search-Engines
```

You should see `client`, `gateway`, `scripts` and `README.md` when you list the folder (`dir` on Windows, `ls` on macOS or Linux).

## Ports

| Service | Port(s) | Role |
|---------|---------|------|
| Gateway | 8000 | Receives client requests, coordinates writes and transactions, fails searches over to replicas |
| Index shards | 8001, 8002, 8003 | Each stores the documents where `doc_id % 3` is its shard number; together they elect a leader and run the lock |
| Replicas | 8011, 8012, 8013 | Each stores a full copy of all documents |
| Broker | 9000 | Pub-sub, topic `index.updates` |
| P2P peers | 9101-9104 (9105-9109 in tests) | Chord ring that stores the index as a DHT |

All of these must be free. If the gateway stops with `Address already in use`, another program is using port 8000 (a local database server, for example). Find it with `lsof -nP -iTCP:8000 -sTCP:LISTEN` on macOS or Linux, or `netstat -ano | findstr :8000` on Windows, and stop it while you run the project.

## How to Start the Services

### Linux or macOS (including Codespaces)

```bash
bash scripts/run_all.sh
```

It starts the broker, the 3 shards, the 3 replicas, 4 peers and the gateway in the background, publishes the documents into the peer ring, then opens the client menu in the same terminal. Everything stops when you quit the client. Service output goes to `logs/`, not the terminal.

### Windows

```bat
scripts\run_all.bat
```

(In PowerShell, put `.\` in front.) It opens a separate window for every service and runs the client in the window you started it from. Close the other windows when you are done.

### By hand (any system)

Start the broker first and the gateway after the members, because the gateway asks every member for its state when it starts.

```text
Terminal 1:   python3 broker/broker.py
Terminal 2-4: python3 index_node/index_node.py 8001     (then 8002, 8003)
Terminal 5-7: python3 replica/replica.py 8011           (then 8012, 8013)
Terminal 8:   python3 p2p/peer.py 9101
Terminal 9-11: python3 p2p/peer.py 9102 --join 9101     (then 9103, 9104 the same way)
Once:         python3 scripts/p2p_cli.py publish 9101
Terminal 12:  python3 gateway/gateway.py
Terminal 13:  python3 client/client.py
```

The gateway keeps a durable log in `logs/gateway_wal.jsonl` (Milestone 5). When every member it finds has just started with the original documents, it knows the log is from an earlier run and archives it as `logs/gateway_wal.jsonl.prev`. `python3 gateway/gateway.py --fresh` starts a new log on purpose.

## The Client

`python3 client/client.py` opens this menu:

```text
1. Search documents
2. Add or update a document
3. Check synchronization status
4. Search through the peer-to-peer overlay
5. Show the peer-to-peer ring
6. Show coordination / elected leader status (M4)
7. Demonstrate conflicting document updates (M4)
8. Observe leader replacement (M4; crash the leader from another terminal)
9. Exit
10. Run a document transaction with safe retry (M5)
11. Demonstrate search failover (M5; stop one shard when asked)
12. Demonstrate recovery (M5; restart the stopped node when asked)
```

Every action is also a command line option, so you can run it from a second terminal while the services are running. Add `--show-wire` to see each message before marshalling, on the wire, and after unmarshalling.

## How to Run the Demo

Start the services first (see above), then run these from a second terminal.

### Milestones 1 and 2: search, updates, pub-sub, sync

```bash
python3 client/client.py --search "distributed systems"
python3 client/client.py --update 16 "Raft" "Leader election and log replication"
python3 client/client.py --status
python3 client/client.py --search "distributed systems" --show-wire
python3 scripts/demo_marshalling.py
```

What to look for:

1. **Request-reply:** a search returns numbered results with title, ID and score.
2. **Group message:** after `--update`, 6 members (3 shards, 3 replicas) show `status=ack` and the output ends with `All members synchronized: YES`.
3. **Pub-sub:** the same output shows `Pub-sub event delivered to: 6 subscriber(s)`.
4. **Sync proof:** every replica reports the same `digest`, and each shard's digest matches the replicas' record for that shard.
5. **New data is searchable:** after adding document 16, `--search "raft"` returns it.

### Milestone 3: peer-to-peer lookup

```bash
python3 client/client.py --p2p-ring
python3 client/client.py --p2p-search "distributed systems"
python3 scripts/p2p_cli.py lookup 9103 systems
python3 scripts/p2p_cli.py get-doc 9102 3
```

The ring lists every peer in id order. A lookup prints the hop path through the ring and the owner of the key; every entry peer finds the same owner. For a guided walk-through of join, leave and crash (stop `run_all` first; it uses ports 9101-9105): `python3 scripts/p2p_demo.py --pause`.

### Milestone 4: coordination

```bash
python3 scripts/coord_cli.py status
python3 client/client.py --demo-conflict 16
python3 scripts/coord_cli.py race
python3 scripts/coord_cli.py race --unsafe
python3 scripts/coord_cli.py events --last 30
```

`status` shows the leader every node agrees on, its term, each node's Lamport clock and the lock. `--demo-conflict` sends two updates of the same document at once; the lock makes them run one after the other. `race --unsafe` shows the lost writes the lock prevents. For leader failure, run `python3 client/client.py --observe-leader 60` in one terminal and `python3 scripts/coord_cli.py crash-leader` in another: the client reports the new leader. Guided version (stop `run_all` first): `python3 scripts/coord_demo.py --pause`.

### Milestone 5: transactions, replication, failure and recovery

```bash
python3 client/client.py --txn 16 "Raft" "Leader election and log replication" --evidence-file logs/m5_txn_evidence.json
python3 client/client.py --demo-failover "load balancing" --evidence-file logs/m5_failover_evidence.json
```

When `--demo-failover` says "Now stop ONE index shard", stop shard 8002: close its window (Windows), or run `pkill -f "index_node/index_node.py 8002"` (macOS or Linux). Leave it stopped, then:

```bash
python3 client/client.py --demo-recovery 16 --evidence-file logs/m5_recovery_evidence.json
```

When it prints `python index_node/index_node.py 8002`, run that command in a new terminal from the repository root.

What to look for:

1. **Transaction commit:** `Outcome: COMMITTED`, `Prepare votes:` with all six `yes`, six `status=ack` lines and `All members synchronized: YES`.
2. **Safe retry:** rerunning the same transaction with `--txn-id <the printed id>` shows `Duplicate: YES` and the same update ID; nothing is applied twice.
3. **Fault detection and failover:** the failover demo reports 8002 down, the search still returns the same documents with `partition 1: replica-8011 <- failover to a full replica`, and a transaction sent during the failure is `ABORTED` with `Reason: members not ready: 8002` and leaves no trace.
4. **Recovery:** after 8002 restarts, the next transaction's prepare phase replays the updates 8002 missed, the transaction commits on all six members, and every check prints `PASS`.
5. **Gateway restart:** stop the gateway (close its window, or `pkill -f gateway/gateway.py`), start it again with `python3 gateway/gateway.py`, and retry an old transaction id: the gateway still answers `Duplicate: YES` from its durable log.

`logs/gateway.log` shows the coordinator's side: `PREPARE index-8002 votes NO`, `TXN ... ABORT`, `TXN ... COMMIT`, `PREPARE ... is behind ... replaying`, and `RECOVERED` after a restart.

Exit codes for `--txn`: 0 committed, 2 definitely not applied (aborted, rejected, not sent), 3 uncertain, 1 invalid reply or bad input.

## How to Reproduce the Tests

Each integration test starts its own processes, so stop `run_all` first. The client unit tests need no services.

```bash
python3 tests/test_client_m2.py       # 9 client tests: marshalling, request building, bad replies
python3 tests/test_client_m4.py       # 14 client tests: logical clock and coordination requests
python3 tests/test_client_m5.py       # 27 client tests: transactions, retries, failover and recovery demos
python3 tests/test_integration.py     # M1: search round trip and one shard down      -> ALL TESTS PASSED
python3 tests/test_sync.py            # M2: updates, acks, pub-sub, crash, catch-up    -> ALL SYNC TESTS PASSED
python3 tests/test_p2p.py             # M3: ring, DHT, lookup, join, leave, crash      -> ALL P2P TESTS PASSED
python3 tests/test_coordination.py    # M4: clocks, election, lock, leader failure     -> ALL COORDINATION TESTS PASSED
python3 tests/test_txn_m5.py          # M5: commit, retry, abort, recovery, restarts   -> ALL M5 TRANSACTION TESTS PASSED
```

`tests/test_txn_m5.py` also runs the client's `--demo-failover` and `--demo-recovery` by itself, stopping and restarting shard 8002 where a person would. It keeps the gateway's durable log in a temporary file, so `logs/gateway_wal.jsonl` is not touched.

`tests/test_index_node.py` tests a single node with a stand-in broker. Do not run the real broker for it. Start one node first, then run the test:

```bash
python3 index_node/index_node.py 8001
python3 tests/test_index_node.py
```

The full list of test cases and expected results, milestone by milestone, is in `tests/test_cases.md`.

## Logs and Evidence

Every service writes a timestamped log to `logs/`, one file per service (`gateway.log`, `client.log`, `broker-9000.log`, `index-8001.log`, `replica-8011.log`, and so on). The `.log` files are not committed to git.

```bash
ls logs
tail -f logs/gateway.log        # watch live while you run a transaction (Ctrl+C to stop)
```

On Windows, use `dir logs` and `Get-Content logs\gateway.log -Wait` (PowerShell).

The demos write evidence JSON when given `--evidence-file` (for example `logs/m5_failover_evidence.json`). Collect it from a real run of the full system, together with the matching `logs/gateway.log` lines.

## Message Format and Marshalling

Every message is one JSON object followed by a newline (`\n`), sent as UTF-8 over a TCP socket. The receiver reads until it sees the newline, which is how it knows where the message ends.

- **Marshal:** Python dict, then `json.dumps`, then add `\n`, then encode to UTF-8 bytes.
- **Unmarshal:** decode, strip the newline, `json.loads`, then check that it is a JSON object.
- Messages bigger than 1,000,000 bytes, bad JSON and non-object JSON raise a `ProtocolError`.

The functions are in `common/protocol.py`. Since Milestone 4, client requests, gateway replies and every message between index nodes also carry a Lamport timestamp, `lamport_ts`.

Search request and reply (`served_by` and `degraded` were added in Milestone 5):

```json
{"request_id": "1234", "query": "distributed systems"}
{"request_id": "1234", "results": [{"doc_id": 1, "title": "Introduction to Distributed Systems", "score": 3}],
 "served_by": {"0": "index-8001", "1": "replica-8011", "2": "index-8003"}, "degraded": false}
```

Index update (gateway to each member) and the member's ack:

```json
{"msg_type": "index_update", "update_id": 1, "doc": {"doc_id": 16, "title": "Raft", "body": "Leader election and log replication"}}
{"msg_type": "ack", "update_id": 1, "doc_count": 16, "digest": "a0eb543c3863", "next_update_id": 2}
```

Transaction request and reply (Milestone 5). `txn_id` is chosen by the client and stays the same on every retry:

```json
{"request_id": "..", "msg_type": "txn_update", "txn_id": "txn-..", "doc": {"doc_id": 16, "title": "Raft", "body": ".."}}
{"request_id": "..", "msg_type": "txn_result", "txn_id": "txn-..", "outcome": "committed", "update_id": 5,
 "duplicate": false, "votes": {"8001": "yes", "8002": "yes", "8003": "yes", "8011": "yes", "8012": "yes", "8013": "yes"},
 "shards": {..}, "replicas": {..}, "in_sync": true}
{"request_id": "..", "msg_type": "txn_result", "txn_id": "txn-..", "outcome": "aborted",
 "reason": "members not ready: 8002", "duplicate": false, "votes": {"8002": "no", "..": "yes"}}
```

The full client-gateway contract for Milestone 5 is in `docs/M5_CLIENT_INTEGRATION.md`.

## System Components

| File | What it does |
|------|--------------|
| `client/client.py` | Menu and command line client: search, update, status, P2P, coordination and transaction commands, the M4/M5 demos and evidence files |
| `gateway/gateway.py` | Listens on 8000, one thread per client. Searches go to all three shards in parallel and are merged; a shard that does not answer is replaced by a full replica for its partition |
| `gateway/coordinator.py` | Group communication and transactions: numbers every write, multicasts it to the 6 members, replays missed updates, compares digests, publishes to the broker, and runs quorum 2PC for `txn_update` |
| `gateway/durable_log.py` | The gateway's write-ahead log (`logs/gateway_wal.jsonl`): every update and transaction outcome is saved to disk before it is acted on |
| `gateway/coord_bridge.py` | Takes and releases the distributed lock from the elected leader; reports leader and lock status |
| `gateway/p2p_bridge.py` | Forwards P2P searches and ring requests, and copies updated documents into the ring |
| `index_node/index_node.py` | One shard. Scores documents, applies updates in `update_id` order (early ones wait in a holdback buffer), subscribes to the broker, 4 worker threads |
| `index_node/coordination.py`, `lamport.py` | Bully leader election, the centralized lock, heartbeats and the Lamport clock |
| `replica/replica.py` | Full copy of all documents. Applies updates in order, acks with its digest, answers searches during failover |
| `broker/broker.py` | Pub-sub broker for topic `index.updates` |
| `p2p/peer.py` | Chord-style peer: finger table, successor list, key replication on the successor, join, leave and crash repair |
| `common/protocol.py`, `common/logger.py` | Marshalling, framing, `request_reply`, the content digest, and timestamped logging |
| `scripts/` | `run_all`, the P2P and coordination command line tools and guided demos |

## Design Summary

### Replication

Every document is stored on its shard (`doc_id % 3`) and on all three replicas, so each document has four copies. In the peer ring, every key is also copied to its owner's successor.

### Consistency model

The gateway is the single sequencer: every write gets the next `update_id`, and every member applies writes strictly in that order (early arrivals wait in a holdback buffer, duplicates are ignored). Members prove they agree by comparing content digests. Transactions add two-phase commit with a prepare buffer on each member. Writes favour availability over all-6 consistency: a transaction commits when the owning shard and a majority of replicas prepare. Searches stay available, because a replica answers for a shard that is down.

### Transactions (two-phase commit)

1. If the `txn_id` was already decided, the stored result is returned with `duplicate: true`; nothing is applied again.
2. The gateway takes the distributed lock, so no other write can run at the same time.
3. **Prepare:** each member is caught up, then sent `prepare_update` so the doc is buffered (not searchable). A member votes yes only if it answers `prepared`.
4. **Commit** if the owning shard and at least 2 of 3 replicas voted yes: the commit record is saved to the durable log, then `commit_update` is sent to every yes-voter. Members that did not prepare catch up later via `index_update` replay. **Abort** otherwise: `abort_update` clears prepared buffers.
5. The result is saved under the `txn_id` and the lock is released.

### Fault tolerance

- **Detection:** the gateway reports a member that refuses or times out as `down`; index nodes detect a dead leader through heartbeats; peers detect a crashed neighbour and repair the ring.
- **Failover:** a replica answers searches for a shard that is down; a new leader is elected when the leader fails, and it rebuilds the lock state.
- **Recovery:** a restarted member is caught up by replay of the updates it missed. A restarted gateway reloads its durable log, so it can still replay old updates, still recognises old `txn_id`s, and finishes a commit that was interrupted by a crash.

### Limitations

- A transaction still aborts if the owning shard is down or fewer than two replicas can prepare.
- Members that miss a quorum commit stay behind until the next catch-up replay (`in_sync: false` until then).
- Members keep documents in memory; if all of them restart, the system starts again from the original documents.
- There is one gateway. Its log survives a restart, but there is no standby gateway while it is down.
- A member that crashes after voting yes is reported as committed with `in_sync: false` and is repaired on the next transaction.
- The gateway's log is never compacted, and pub-sub delivery is at-most-once (the multicast, not the broker, guarantees consistency).
