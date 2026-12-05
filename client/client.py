"""
Client (User / Request Side)
CECS 327 - Distributed Search Engine, Milestones 1-5

Run from the repository root:
    python3 client/client.py
    python3 client/client.py --search "distributed systems"
    python3 client/client.py --update 16 "Raft Consensus" "leader election and log replication"
    python3 client/client.py --status
    python3 client/client.py --p2p-search "distributed systems"
    python3 client/client.py --p2p-ring
    python3 client/client.py --search "distributed systems" --show-wire
    python3 client/client.py --coord-status --show-wire
    python3 client/client.py --demo-conflict 16 --evidence-file logs/m4_conflict.json
    python3 client/client.py --observe-leader 60 --evidence-file logs/m4_leader.json

Milestone 5 (transactions and fault tolerance):
    python3 client/client.py --txn 16 "Raft" "Leader election and log replication"
    python3 client/client.py --txn 16 "Raft" "..." --txn-id txn-<id printed earlier>
    python3 client/client.py --demo-failover "load balancing" --evidence-file logs/m5_failover_evidence.json
    python3 client/client.py --demo-recovery 16 --evidence-file logs/m5_recovery_evidence.json

A transaction carries a txn_id chosen by the client. If no reply arrives the
outcome is UNCERTAIN (the gateway may already have committed), so the client
retries with the SAME txn_id; the gateway deduplicates by txn_id so that a
retry can never apply the update twice.

The client talks ONLY to the gateway at 127.0.0.1:8000. The gateway
handles index shards, group replication, publication to the broker, and
(Milestone 3) lookups through the peer-to-peer overlay.
All TCP messages use the shared common.protocol format: one UTF-8 JSON
object terminated by a newline.
"""

import argparse
import json
import os
import re
import time
from datetime import datetime, timezone
import socket
import subprocess
import sys
import threading
import uuid

# Allow "python3 client/client.py" to import the shared project modules.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from common.logger import get_logger
from common.protocol import MAX_MESSAGE_BYTES, ProtocolError, marshal, recv_bytes, unmarshal

HOST = "127.0.0.1"
PORT = 8000
SOCKET_TIMEOUT_SECONDS = 15
# Milestone 5: an update may wait up to 20 s for the distributed lock
# (gateway/coord_bridge.py LOCK_TIMEOUT) and then multicast to 6 members.
TXN_TIMEOUT_SECONDS = 30
log = get_logger("client")
CLIENT_ID = f"client-{os.getpid()}-{uuid.uuid4().hex[:8]}"


class LamportClock:
    """One thread-safe logical clock per client process (not wall-clock time)."""

    def __init__(self, initial=0):
        if type(initial) is not int or initial < 0:
            raise ValueError("initial logical time must be a non-negative integer")
        self._value = initial
        self._lock = threading.Lock()

    def send(self):
        """Increment for a local send event and return the outgoing timestamp."""
        with self._lock:
            self._value += 1
            return self._value

    def receive(self, remote_time=None):
        """Apply max(local, incoming)+1 on a receive event."""
        if remote_time is not None and (type(remote_time) is not int or remote_time < 0):
            raise ProtocolError("response lamport_ts must be a non-negative integer")
        with self._lock:
            self._value = max(self._value, remote_time or 0) + 1
            return self._value

    def read(self):
        with self._lock:
            return self._value


CLOCK = LamportClock()


def receive_message(client_socket):
    """Read one complete TCP frame and unmarshal the JSON response."""
    return unmarshal(recv_bytes(client_socket))


FAILURE_NOT_SENT = "not_sent"      # M5: the request never reached the gateway
FAILURE_UNCERTAIN = "uncertain"    # M5: request was sent but no valid reply came back


def client_failure(kind, error):
    """M5: describe a failed exchange instead of returning None.

    not_sent  - connecting failed, so the gateway cannot have acted on it.
    uncertain - the bytes were sent, then the reply was lost, late or invalid;
                the gateway MAY have done the work. Never treat as a failure.
    """
    return {"_client_failure": kind, "error": str(error)}


def is_client_failure(response):
    return isinstance(response, dict) and "_client_failure" in response


def exchange_message(request, show_wire=False, report_failure=False, timeout=None):
    """Marshal, send a request to the gateway, and receive its reply.

    By default a failed exchange returns None, exactly as in Milestones 1-4.
    With report_failure=True (Milestone 5) it returns client_failure(...) so a
    caller can tell "never sent" apart from "sent, but no reply".
    """
    timeout = SOCKET_TIMEOUT_SECONDS if timeout is None else timeout
    sent = False
    try:
        # Every client send is a Lamport event. Add metadata without changing
        # the existing query/update/status schema used in Milestones 1-3.
        request = dict(request)
        request["sender_id"] = CLIENT_ID
        request["lamport_ts"] = CLOCK.send()
        wire_request = marshal(request)
        if len(wire_request) > MAX_MESSAGE_BYTES:
            raise ProtocolError("request exceeds the maximum allowed size")

        if show_wire:
            print("\n--- MARSHALLING DEMONSTRATION ---")
            print("1. Before marshalling (Python dictionary):", request)
            print("2. After marshalling (UTF-8 bytes):", wire_request)
            print("3. Unmarshalled request (Python dictionary):", unmarshal(wire_request))

        # One request and one reply per TCP connection, like Milestone 1.
        with socket.create_connection((HOST, PORT), timeout=timeout) as client_socket:
            client_socket.settimeout(timeout)
            sent = True    # from here on, part or all of the request may have arrived
            client_socket.sendall(wire_request)
            log.info("CLOCK SEND local=%d sender=%s request_id=%s",
                     request["lamport_ts"], CLIENT_ID, request["request_id"])
            log.info("SENT: %s", request)

            wire_response = recv_bytes(client_socket)
            response = unmarshal(wire_response)
            # M3 services do not yet echo lamport_ts; a legacy response still
            # advances the local receive clock, without inventing remote time.
            remote_time = response.get("lamport_ts")
            local_time = CLOCK.receive(remote_time)
            log.info("CLOCK RECEIVE remote=%s local=%d sender=%s request_id=%s",
                     remote_time if remote_time is not None else "legacy/absent",
                     local_time, response.get("sender_id", "gateway"), request["request_id"])
            log.info("RECEIVED: %s", response)

        if show_wire:
            print("4. Reply received as bytes:", wire_response)
            print("5. After unmarshalling (Python dictionary):", response)
            print("6. Lamport clock after receive:", CLOCK.read())
            if "lamport_ts" not in response:
                print("   (Gateway has not yet implemented Milestone 4 timestamps.)")
            print("--- END MARSHALLING DEMONSTRATION ---\n")

        # Match the reply to the outgoing request, even across many queries.
        if response.get("request_id") != request["request_id"]:
            raise ProtocolError("gateway returned a mismatched request_id")
        return response

    except ConnectionRefusedError as error:
        log.error("Could not connect to gateway at %s:%d. Start the gateway first.", HOST, PORT)
        failure = client_failure(FAILURE_NOT_SENT, error)
    except (socket.timeout, TimeoutError) as error:
        log.error("Gateway response timed out.")
        failure = client_failure(FAILURE_UNCERTAIN if sent else FAILURE_NOT_SENT,
                                 str(error) or "timed out")
    except (ProtocolError, ConnectionError) as error:
        log.error("Invalid or incomplete message: %s", error)
        failure = client_failure(FAILURE_UNCERTAIN if sent else FAILURE_NOT_SENT, error)
    except OSError as error:
        log.error("Network error: %s", error)
        failure = client_failure(FAILURE_UNCERTAIN if sent else FAILURE_NOT_SENT, error)
    return failure if report_failure else None


def send_request(query, show_wire=False):
    """Milestone 1 search protocol; unchanged for the gateway and shards."""
    if not isinstance(query, str) or not query.strip():
        log.error("Search query cannot be empty.")
        return None
    return exchange_message({"request_id": str(uuid.uuid4()), "query": query.strip()}, show_wire)


def send_update(doc_id, title, body, show_wire=False):
    """Submit a document to the gateway's group coordinator."""
    if type(doc_id) is not int or doc_id < 0:
        log.error("Document ID must be a non-negative integer.")
        return None
    if not isinstance(title, str) or not title.strip():
        log.error("Document title cannot be empty.")
        return None
    if not isinstance(body, str) or not body.strip():
        log.error("Document body cannot be empty.")
        return None

    request = {
        "request_id": str(uuid.uuid4()),
        "msg_type": "update",
        "doc": {"doc_id": doc_id, "title": title.strip(), "body": body.strip()},
    }
    return exchange_message(request, show_wire)


def send_status(show_wire=False):
    """Request the current group replication/synchronization status."""
    request = {"request_id": str(uuid.uuid4()), "msg_type": "status"}
    return exchange_message(request, show_wire)


def send_p2p_search(query, show_wire=False):
    """Milestone 3: search through the peer-to-peer overlay (via the gateway)."""
    if not isinstance(query, str) or not query.strip():
        log.error("Search query cannot be empty.")
        return None
    request = {"request_id": str(uuid.uuid4()), "msg_type": "p2p_search", "query": query.strip()}
    return exchange_message(request, show_wire)


def send_p2p_ring(show_wire=False):
    """Milestone 3: ask the overlay for the list of peers in ring order."""
    request = {"request_id": str(uuid.uuid4()), "msg_type": "p2p_ring"}
    return exchange_message(request, show_wire)


def send_coord_status(show_wire=False):
    """M4: request the elected leader and mutual-exclusion state from gateway.

    The gateway asks the index nodes 8001-8003 (gateway/coord_bridge.py) and
    returns the leader they agree on, its term, and the lock state.
    """
    return exchange_message({"request_id": str(uuid.uuid4()), "msg_type": "coord_status"}, show_wire)


# ---------------------------------------------------------------- Milestone 5: transactions
# Outcomes the client can report. Only COMMITTED and ABORTED come from the
# gateway; the others describe what the CLIENT knows when it has no decision.
TXN_COMMITTED = "COMMITTED"      # gateway: every member applied the update
TXN_ABORTED = "ABORTED"          # gateway: nothing was applied
TXN_REJECTED = "REJECTED"        # gateway refused before doing any work (bad input, no lock, old gateway)
TXN_UNCERTAIN = "UNCERTAIN"      # sent, no valid reply: it may or may not have committed
TXN_NOT_SENT = "NOT_SENT"        # could not connect: the gateway never saw it
TXN_INVALID = "INVALID"          # a reply arrived but breaks the contract (wrong txn_id, missing fields)

# Error types the gateway returns BEFORE it changes anything (gateway.py,
# coordinator.handle_update). Any other error could come mid-commit.
SAFE_REJECT_ERRORS = {"invalid_request", "invalid_json", "lock_unavailable"}
RETRYABLE_OUTCOMES = {TXN_UNCERTAIN, TXN_NOT_SENT}


def new_txn_id():
    """A globally unique transaction id chosen by the client (kept across retries)."""
    return f"txn-{uuid.uuid4()}"


def build_txn_request(doc_id, title, body, txn_id):
    """Build one txn_update request, or None if the input is invalid.

    Each attempt gets a NEW request_id (one per TCP exchange) but the SAME
    txn_id, which is what the gateway deduplicates on.
    """
    if type(doc_id) is not int or doc_id < 0:
        log.error("Document ID must be a non-negative integer.")
        return None
    if not isinstance(title, str) or not title.strip():
        log.error("Document title cannot be empty.")
        return None
    if not isinstance(body, str) or not body.strip():
        log.error("Document body cannot be empty.")
        return None
    if not isinstance(txn_id, str) or not txn_id.strip():
        log.error("Transaction ID cannot be empty.")
        return None
    return {
        "request_id": str(uuid.uuid4()),
        "msg_type": "txn_update",
        "txn_id": txn_id.strip(),
        "doc": {"doc_id": doc_id, "title": title.strip(), "body": body.strip()},
    }


def send_transaction(doc_id, title, body, txn_id, show_wire=False, timeout=None):
    """Send ONE transaction attempt. Returns (request, reply-or-client_failure)."""
    request = build_txn_request(doc_id, title, body, txn_id)
    if request is None:
        return None, None
    timeout = TXN_TIMEOUT_SECONDS if timeout is None else timeout
    return request, exchange_message(request, show_wire, report_failure=True, timeout=timeout)


def classify_txn(response, txn_id):
    """Turn one reply into an outcome. Never infer a commit the gateway did not state."""
    if response is None:
        return TXN_INVALID
    if is_client_failure(response):
        return TXN_NOT_SENT if response["_client_failure"] == FAILURE_NOT_SENT else TXN_UNCERTAIN
    if not isinstance(response, dict):
        return TXN_INVALID
    if "error" in response and response.get("msg_type") != "txn_result":
        return TXN_REJECTED if response.get("error_type") in SAFE_REJECT_ERRORS else TXN_UNCERTAIN
    if response.get("msg_type") != "txn_result":
        return TXN_INVALID
    if response.get("txn_id") != txn_id:
        return TXN_INVALID
    outcome = response.get("outcome")
    if outcome == "committed":
        update_id = response.get("update_id")
        return TXN_COMMITTED if type(update_id) is int and update_id >= 1 else TXN_INVALID
    if outcome == "aborted":
        return TXN_ABORTED
    return TXN_INVALID


def run_transaction(doc_id, title, body, txn_id=None, retries=2, backoff_seconds=1.0,
                    show_wire=False, timeout=None):
    """Run a transaction with SAFE retries and return a record of every attempt.

    Retries happen only when the outcome is UNCERTAIN or NOT_SENT, and always
    with the same txn_id, so a reply lost after a commit is answered by the
    gateway's stored result (duplicate=true) instead of a second update.
    """
    txn_id = txn_id or new_txn_id()
    record = {"txn_id": txn_id, "doc_id": doc_id, "attempts": [],
              "outcome": None, "response": None, "started_at_utc": utc_now()}
    if type(retries) is not int or retries < 0:
        log.error("Retries must be a non-negative integer.")
        record["outcome"] = TXN_INVALID
        return record
    for attempt in range(1, retries + 2):
        request, response = send_transaction(doc_id, title, body, txn_id, show_wire, timeout)
        if request is None:
            record["outcome"] = TXN_INVALID
            record["input_error"] = True
            return record
        outcome = classify_txn(response, txn_id)
        log.info("TXN %s attempt=%d request_id=%s outcome=%s", txn_id, attempt,
                 request["request_id"], outcome)
        record["attempts"].append({"attempt": attempt, "request_id": request["request_id"],
                                   "at_utc": utc_now(), "outcome": outcome, "response": response})
        record["outcome"], record["response"] = outcome, response
        if outcome not in RETRYABLE_OUTCOMES or attempt > retries:
            break
        delay = backoff_seconds * attempt
        print(f"Transaction {txn_id}: {outcome} on attempt {attempt}; "
              f"retrying with the same txn_id in {delay:g}s...")
        time.sleep(delay)
    # A later "not applied" answer cannot cancel an earlier attempt whose reply
    # was lost: that attempt may have committed. Only a txn_result (which the
    # gateway looks up by txn_id) can settle it.
    earlier_uncertain = any(a["outcome"] == TXN_UNCERTAIN for a in record["attempts"][:-1])
    if earlier_uncertain and record["outcome"] in (TXN_REJECTED, TXN_NOT_SENT):
        record["outcome"] = TXN_UNCERTAIN
        record["note"] = "an earlier attempt was sent without a reply; its outcome is unknown"
    return record


def display_txn_result(record):
    """Explain the final outcome of a transaction to the user."""
    if not record:
        return
    outcome, response = record.get("outcome"), record.get("response") or {}
    print("\nTransaction Result")
    print("------------------")
    print("Transaction ID:", record.get("txn_id"))
    print("Attempts:", len(record.get("attempts", [])))
    print("Outcome:", outcome)
    if outcome == TXN_COMMITTED:
        print("Update ID:", response.get("update_id"))
        if response.get("duplicate"):
            print("Duplicate: YES - the gateway had already committed this txn_id; "
                  "it returned the stored result and applied nothing new.")
        display_members(response.get("shards"), "Index shards")
        display_members(response.get("replicas"), "Replicas")
        print("\nAll members synchronized:", "YES" if response.get("in_sync") else "NO")
        if response.get("in_sync") is False:
            print("Committed, but some members have not acknowledged yet; "
                  "the gateway repairs them by replaying missed updates.")
    elif outcome == TXN_ABORTED:
        print("Reason:", response.get("reason", "not given"))
        if response.get("duplicate"):
            print("Duplicate: YES - this txn_id was already decided as aborted.")
        print("Nothing was applied. Send a NEW transaction (new txn_id) to try again.")
    elif outcome == TXN_REJECTED:
        print(f"Gateway refused it before changing anything "
              f"({response.get('error_type')}): {response.get('error')}")
        if response.get("error_type") == "invalid_request" and "query" in str(response.get("error", "")):
            print("This gateway does not support 'txn_update' yet (it treated it as a search).")
    elif outcome == TXN_UNCERTAIN:
        print("No valid reply. The gateway MAY have committed this transaction.")
        print("Do NOT assume it failed. Retry with the same id to learn the outcome:")
        print(f"  python client/client.py --txn {record.get('doc_id')} \"<title>\" \"<body>\" "
              f"--txn-id {record.get('txn_id')}")
    elif outcome == TXN_NOT_SENT:
        print("The gateway could not be reached, so nothing was sent or applied.")
    else:
        print("The reply did not match the transaction contract; see logs/client.log.")
    votes = response.get("votes") if isinstance(response, dict) else None
    if isinstance(votes, dict) and votes:
        print("Prepare votes:", ", ".join(f"{k}={v}" for k, v in sorted(votes.items())))


def txn_exit_code(outcome):
    """0 committed, 2 definitely not applied (aborted/rejected/not sent), 3 uncertain, 1 other."""
    if outcome == TXN_COMMITTED:
        return 0
    if outcome in (TXN_ABORTED, TXN_REJECTED, TXN_NOT_SENT):
        return 2
    if outcome == TXN_UNCERTAIN:
        return 3
    return 1


def display_coord_status(response):
    """Display the M4 status contract; do not infer unavailable coordinator state."""
    if response is not None and response.get("error_type") == "invalid_request" \
            and "query" in str(response.get("error", "")):
        print("\nThis gateway does not support coordination status (it is an older version).")
        print("Use the Milestone 4 gateway, which answers 'coord_status'.")
        return
    if display_error(response):
        return
    if response.get("msg_type") != "coord_status_result":
        log.error("Unexpected coordination response: %s", response)
        return
    leader = response.get("leader") or {}
    mutex = response.get("mutex") or {}
    if not isinstance(leader, dict) or not isinstance(mutex, dict):
        log.error("Gateway sent malformed coordinator status: %s", response)
        return
    print("\nCoordination Status")
    print("-------------------")
    print("Current leader:", leader.get("id", "Unknown"))
    print("Leader address/port:", leader.get("port", "Unknown"))
    print("Election epoch:", leader.get("term", "Unknown"))
    print("Shared resource:", mutex.get("resource", "Unknown"))
    print("Current lock holder:", mutex.get("owner", "None"))
    print("Requests queued:", mutex.get("queue_length", "Unknown"))
    print("Gateway Lamport timestamp:", response.get("lamport_ts", "Not supplied"))
    if response.get("nodes") is not None:
        print("Node clocks / membership:")
        print(json.dumps(response["nodes"], indent=2, sort_keys=True))


def utc_now():
    """UTC timestamps for evidence files; NOT a substitute for Lamport time."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def write_evidence(path, record):
    """Write auditable client-observed evidence, without inventing server events."""
    if not path:
        return
    try:
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        with open(path, "w", encoding="utf-8") as output:
            json.dump(record, output, indent=2, sort_keys=True)
            output.write("\n")
        print(f"Evidence written to: {path}")
    except OSError as exc:
        log.error("Could not save evidence at %s: %s", path, exc)
        raise


def parse_child_update(output):
    """Extract the actual structured gateway reply printed by a child process."""
    match = re.search(r"^M4_RESULT_JSON=(.+)$", output, re.MULTILINE)
    if not match:
        return None
    try:
        value = json.loads(match.group(1))
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, dict) else None


def verify_group_reply(response):
    """Check one response: distinct network members acknowledged and agreed."""
    if not isinstance(response, dict) or response.get("msg_type") != "update_result":
        return False
    if type(response.get("update_id")) is not int or response["update_id"] < 1:
        return False
    if response.get("in_sync") is not True:
        return False
    shards, replicas = response.get("shards"), response.get("replicas")
    if not isinstance(shards, dict) or len(shards) != 3:
        return False
    if not isinstance(replicas, dict) or len(replicas) != 3:
        return False
    if not all(isinstance(info, dict) and info.get("status") == "ack"
               for info in [*shards.values(), *replicas.values()]):
        return False
    digests = [r.get("digest") for r in replicas.values()]
    return all(isinstance(digest, str) and digest for digest in digests) \
        and len(set(digests)) == 1


def verify_final_status(status, highest_update_id, winning_reply):
    """Confirm every shard/replica is caught up and replicas match the last write."""
    if not isinstance(status, dict) or status.get("msg_type") != "status_result":
        return False
    if status.get("in_sync") is not True:
        return False
    shards, replicas = status.get("shards"), status.get("replicas")
    if not isinstance(shards, dict) or len(shards) != 3:
        return False
    if not isinstance(replicas, dict) or len(replicas) != 3:
        return False
    for info in [*shards.values(), *replicas.values()]:
        if not isinstance(info, dict) or info.get("status") != "ack":
            return False
        next_id = info.get("next_update_id")
        if type(next_id) is not int or next_id <= highest_update_id:
            return False
    digests = [r.get("digest") for r in replicas.values()]
    expected = [r.get("digest") for r in winning_reply["replicas"].values()]
    return bool(digests[0]) and len(set(digests)) == 1 and digests[0] == expected[0]


def demo_conflicting_updates(doc_id, show_wire=False, evidence_file=None):
    """Run two competing CLIENT PROCESSES; check replies plus final sync state.

    Each update acquires the elected leader's distributed lock (gateway-8000).
    Client checks prove total order and replica agreement; LOCK GRANTED /
    LOCK RELEASED lines in the leader's index log show mutual exclusion.
    """
    if type(doc_id) is not int or doc_id < 0:
        log.error("Document ID must be a non-negative integer.")
        return 1
    print(f"\nM4 contention demo: 2 client processes updating doc_id={doc_id}")
    print("Each writes a different version of the same shared document.")
    print("The gateway acquires the distributed lock (gateway-8000-<token>) for each update.")
    record = {
        "scenario": "two_client_write_contention", "captured_at_utc": utc_now(),
        "document_id": doc_id, "gateway": f"{HOST}:{PORT}",
        "clients": [], "checks": {},
        "limitations": "Client checks verify ordered update_ids and replica agreement. "
                       "Pair with leader logs showing LOCK GRANTED/RELEASED for gateway-8000-<token>."
    }
    children = []
    try:
        for tag in ("A", "B"):
            cmd = [sys.executable, os.path.abspath(__file__), "--update", str(doc_id),
                   f"Milestone 4 Version {tag}", f"Concurrent write from client {tag}",
                   "--gateway-host", HOST, "--gateway-port", str(PORT), "--result-json"]
            if show_wire:
                cmd.append("--show-wire")
            children.append((tag, subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                                   stderr=subprocess.STDOUT, text=True)))
    except OSError as exc:
        log.error("Could not launch independent clients: %s", exc)
        for _, child in children:
            child.kill()
            child.communicate()
        record["checks"]["clients_started"] = False
        write_evidence(evidence_file, record)
        return 1

    responses = []
    for tag, child in children:
        output, _ = child.communicate()
        print(f"\n--- Client {tag} (pid={child.pid}) ---")
        # Keep the useful human-readable display, but exclude the machine marker.
        print("\n".join(line for line in output.rstrip().splitlines()
                        if not line.startswith("M4_RESULT_JSON=")))
        response = parse_child_update(output)
        item = {"client": tag, "pid": child.pid, "exit_code": child.returncode,
                "update_id": response.get("update_id") if response else None,
                "gateway_reply": response}
        record["clients"].append(item)
        if child.returncode == 0 and verify_group_reply(response):
            responses.append(response)

    ids = [r["update_id"] for r in responses]
    record["checks"]["two_successful_acknowledged_updates"] = len(ids) == 2
    record["checks"]["distinct_total_order_ids"] = len(ids) == 2 and len(set(ids)) == 2

    # A separate request checks the state AFTER both child processes have exited.
    final = send_status() if len(ids) == 2 else None
    record["final_status"] = final
    record["checks"]["final_replica_and_shard_agreement"] = False
    if len(ids) == 2 and len(set(ids)) == 2:
        winner = max(responses, key=lambda r: r["update_id"])
        record["checks"]["final_replica_and_shard_agreement"] = verify_final_status(
            final, winner["update_id"], winner)
    passed = all(record["checks"].values())
    record["client_verification_passed"] = passed
    print("\nClient verification:")
    for name, value in record["checks"].items():
        print(f"  {name}: {'PASS' if value else 'FAIL'}")
    if passed:
        print("  Ordered update IDs:", sorted(ids))
        print("  After both updates: three replicas agree and all six members are caught up.")
        print("  Distributed lock: look for LOCK GRANTED/RELEASED to gateway-8000-<token>")
        print("  in the elected leader's log (usually logs/index-8003.log while it leads).")
    else:
        print("  RESULT: not verified. Inspect gateway and replica logs.")
    write_evidence(evidence_file, record)
    return 0 if passed else 1


def current_leader(response):
    """Extract a real elected leader ID from the agreed M4 status response."""
    if not isinstance(response, dict) or response.get("msg_type") != "coord_status_result":
        return None
    leader = response.get("leader")
    if not isinstance(leader, dict):
        return None
    ident = leader.get("id")
    return ident if isinstance(ident, str) and ident.strip() else None


def observe_leader_change(seconds, evidence_file=None, poll_seconds=1.0):
    """Watch an M4 gateway report a DIFFERENT leader, then test read availability.

    The index nodes run the Bully election; the gateway reports the leader
    through coord_status. This client only watches; it never kills a leader.
    """
    if seconds <= 0:
        log.error("Observation time must be greater than zero.")
        return 1
    record = {"scenario": "leader_change_observation", "captured_at_utc": utc_now(),
              "gateway": f"{HOST}:{PORT}", "observations": [], "checks": {},
              "limitations": "Requires M4 leader-election service and server election logs; "
                             "this observer does not elect or terminate a node."}
    baseline = send_coord_status()
    original = current_leader(baseline)
    if original is None:
        print("\nNo M4 elected leader reported. The gateway must support 'coord_status'.")
        record["checks"]["baseline_available"] = False
        write_evidence(evidence_file, record)
        return 1
    print(f"\nCurrent elected leader: {original}. Monitoring for up to {seconds:g} seconds.")
    print("Stop the leader from a SEPARATE terminal using your team's failover plan.")
    record["observations"].append({"at_utc": utc_now(), "leader": original,
                                    "response": baseline})
    deadline = time.monotonic() + seconds
    replacement = None
    try:
        while time.monotonic() < deadline:
            time.sleep(min(poll_seconds, max(0, deadline - time.monotonic())))
            status = send_coord_status()
            candidate = current_leader(status)
            # A temporary unavailable coordinator isn't proof of any election.
            if candidate is None:
                continue
            if candidate != original:
                replacement = candidate
                record["observations"].append({"at_utc": utc_now(),
                                                "leader": candidate, "response": status})
                break
    except KeyboardInterrupt:
        print("\nObserver interrupted.")
    record["checks"]["leader_changed"] = replacement is not None
    if replacement:
        print(f"Leader changed: {original} -> {replacement}")
        response = send_request("distributed systems")
        record["post_change_search"] = response
        record["checks"]["search_after_change"] = isinstance(response, dict) \
            and isinstance(response.get("results"), list) and "error" not in response
        print("Search after leader change:",
              "PASS" if record["checks"]["search_after_change"] else "FAIL")
    else:
        print("No replacement leader observed. Check election or increase the observation window.")
    passed = all(record["checks"].values())
    record["client_verification_passed"] = passed
    write_evidence(evidence_file, record)
    if passed:
        print("Client observed leader replacement and a successful search request.")
        print("The election itself is in logs/index-800x.log (ELECTION and I AM THE LEADER lines).")
    return 0 if passed else 1


# ---------------------------------------------------------------- Milestone 5: fault-tolerance demos
SHARD_PORTS = ("8001", "8002", "8003")


def restart_command(port):
    """The command a person runs to bring a stopped member back."""
    script = "index_node/index_node.py" if str(port) in SHARD_PORTS else "replica/replica.py"
    return f"python {script} {port}"


def wait_for_status(predicate, seconds, poll_seconds=1.0):
    """Poll the gateway's status until predicate(summary) is true or time runs out.

    Returns (status, summary, elapsed_seconds, matched).
    """
    start = time.monotonic()
    status, summary = None, status_summary(None)
    while True:
        status = send_status()
        summary = status_summary(status)
        elapsed = time.monotonic() - start
        if predicate(summary):
            return status, summary, elapsed, True
        if elapsed >= seconds:
            return status, summary, elapsed, False
        time.sleep(poll_seconds)


def demo_token(prefix):
    """A word that appears in no document, so a search proves where a write landed."""
    return f"{prefix}{uuid.uuid4().hex[:8]}"


def print_checks(checks):
    print("\nClient verification:")
    for name, value in checks.items():
        print(f"  {name}: {'PASS' if value else 'FAIL'}")


def demo_failover(query, doc_id=16, wait_seconds=60, poll_seconds=1.0,
                  evidence_file=None, show_wire=False):
    """M5 failure scenario, observed from the client.

    1. all 6 members up; baseline search
    2. a PERSON stops one member in another terminal; the client waits until
       the gateway's status reports it down (fault detection)
    3. the same search must still return the baseline documents, served by a
       replica for the dead shard's partition (failover)
    4. a transaction during the failure must get a definite answer; if ABORTED
       it must leave no trace, if COMMITTED it must be searchable
    The client never kills a process itself.
    """
    if not isinstance(query, str) or not query.strip():
        log.error("Search query cannot be empty.")
        return 1
    if type(doc_id) is not int or doc_id < 0 or wait_seconds <= 0:
        log.error("Document ID must be a non-negative integer and the wait time positive.")
        return 1
    query = query.strip()
    record = {"scenario": "m5_failover", "captured_at_utc": utc_now(), "gateway": f"{HOST}:{PORT}",
              "query": query, "checks": {},
              "limitations": "Client-observed evidence. The person running the demo stops the node; "
                             "pair with gateway logs showing the failover and the abort/commit decision."}

    print(f"\nM5 failover demo: search '{query}' before and after a node failure")
    status = send_status()
    before = status_summary(status)
    record["baseline_status"] = status
    record["checks"]["baseline_all_members_up"] = before["valid"] and not before["down"]
    if not record["checks"]["baseline_all_members_up"]:
        print("Start every service first (scripts/run_all) - some members are already down:",
              before["down"] or "status unavailable")
        print_checks(record["checks"])
        write_evidence(evidence_file, record)
        return 1

    baseline = send_request(query, show_wire)
    base = search_health(baseline)
    record["baseline_search"] = baseline
    record["checks"]["baseline_search_ok"] = base["ok"] and bool(base["doc_ids"])
    print("Baseline results (doc ids):", base["doc_ids"])

    print(f"\nNow stop ONE index shard in another window (for example close the 'shard 8002'")
    print(f"window, or press Ctrl+C in it). Waiting up to {wait_seconds:g}s for the gateway to detect it...")
    status, during, elapsed, detected = wait_for_status(lambda s: s["valid"] and bool(s["down"]),
                                                        wait_seconds, poll_seconds)
    record["failure_status"] = status
    record["failed_members"] = during["down"]
    record["detected_after_seconds"] = round(elapsed, 2)
    record["checks"]["fault_detected"] = detected
    if not detected:
        print("No member was reported down. Stop a node and run the demo again.")
        print_checks(record["checks"])
        write_evidence(evidence_file, record)
        return 1
    print(f"Fault detected after {elapsed:.1f}s: member(s) down = {', '.join(during['down'])}")

    after = send_request(query, show_wire)
    now = search_health(after)
    record["search_during_failure"] = after
    display_results(after)
    record["checks"]["search_available_during_failure"] = now["ok"]
    record["checks"]["results_match_baseline"] = now["ok"] and sorted(map(str, now["doc_ids"])) \
        == sorted(map(str, base["doc_ids"]))
    record["checks"]["replica_served_failed_partition"] = bool(now["failover_partitions"])
    record["checks"]["gateway_reports_not_degraded"] = now["degraded"] is False
    if not now["served_by"]:
        print("Note: the gateway sent no 'served_by' field, so replica failover cannot be shown.")

    token = demo_token("m5fail")
    print(f"\nSending a transaction for doc {doc_id} while {', '.join(during['down'])} is down...")
    txn = run_transaction(doc_id, "M5 failover transaction",
                          f"Written while a member was down {token}", retries=1, show_wire=show_wire)
    display_txn_result(txn)
    record["transaction"] = txn
    record["checks"]["txn_outcome_definite"] = txn["outcome"] in (TXN_COMMITTED, TXN_ABORTED)
    probe = search_health(send_request(token))
    status_after = send_status()
    record["status_after_txn"] = status_after
    if txn["outcome"] == TXN_ABORTED:
        later = status_summary(status_after)
        same = {p: d for p, d in later["replica_digests"].items() if p in before["replica_digests"]}
        record["checks"]["aborted_txn_left_no_trace"] = probe["ok"] and not probe["doc_ids"] \
            and bool(same) and all(before["replica_digests"][p] == d for p, d in same.items())
    elif txn["outcome"] == TXN_COMMITTED:
        record["checks"]["committed_txn_is_searchable"] = probe["ok"] and doc_id in probe["doc_ids"]

    passed = all(record["checks"].values())
    record["client_verification_passed"] = passed
    print_checks(record["checks"])
    print("Leave the node stopped and run --demo-recovery next to show recovery."
          if passed else "RESULT: not verified. Inspect logs/gateway.log and the node logs.")
    write_evidence(evidence_file, record)
    return 0 if passed else 1


def demo_recovery(doc_id, wait_seconds=90, poll_seconds=1.0, evidence_file=None, show_wire=False):
    """M5 recovery, observed from the client (run after --demo-failover).

    1. a member is down or behind; a PERSON restarts it
    2. the client waits until the gateway reports all 6 members up again
    3. a NEW transaction commits on all members and is searchable
    4. retrying the SAME txn_id returns the stored result (duplicate) with the
       same update_id, which shows that a retry cannot apply an update twice
    5. final status: all members in sync
    """
    if type(doc_id) is not int or doc_id < 0 or wait_seconds <= 0:
        log.error("Document ID must be a non-negative integer and the wait time positive.")
        return 1
    record = {"scenario": "m5_recovery", "captured_at_utc": utc_now(), "gateway": f"{HOST}:{PORT}",
              "document_id": doc_id, "checks": {},
              "limitations": "Client-observed evidence. The person running the demo restarts the node; "
                             "pair with gateway logs showing the replay of missed updates."}
    status = send_status()
    start = status_summary(status)
    record["start_status"] = status
    record["checks"]["failure_present_at_start"] = start["valid"] and bool(start["down"] or start["behind"])
    print(f"\nM5 recovery demo for doc {doc_id}")
    if start["down"]:
        print("Members down:", ", ".join(start["down"]))
        print("Restart them now in another window:")
        for port in start["down"]:
            print("  " + restart_command(port))
    elif not record["checks"]["failure_present_at_start"]:
        print("No member is down or behind. Run --demo-failover first (and leave the node stopped).")

    print(f"Waiting up to {wait_seconds:g}s for all 6 members to answer...")
    status, up, elapsed, recovered = wait_for_status(lambda s: s["valid"] and not s["down"],
                                                     wait_seconds, poll_seconds)
    record["status_after_restart"] = status
    record["recovered_after_seconds"] = round(elapsed, 2)
    record["members_behind_before_write"] = up["behind"]
    record["checks"]["all_members_up_again"] = recovered
    if not recovered:
        print("Some members are still down:", ", ".join(up["down"]) or "status unavailable")
        print_checks(record["checks"])
        write_evidence(evidence_file, record)
        return 1
    print(f"All members answer again after {elapsed:.1f}s.",
          f"Behind (still missing updates): {', '.join(up['behind'])}" if up["behind"] else "None are behind.")

    token = demo_token("m5rec")
    title, body = "M5 recovery transaction", f"Committed after recovery {token}"
    txn = run_transaction(doc_id, title, body, show_wire=show_wire)
    display_txn_result(txn)
    record["transaction"] = txn
    response = txn.get("response") or {}
    record["checks"]["txn_committed_after_recovery"] = txn["outcome"] == TXN_COMMITTED
    record["checks"]["txn_all_members_in_sync"] = response.get("in_sync") is True

    print(f"\nRetrying the SAME txn_id {txn['txn_id']} to show it is not applied twice...")
    retry = run_transaction(doc_id, title, body, txn_id=txn["txn_id"], retries=0, show_wire=show_wire)
    display_txn_result(retry)
    record["duplicate_retry"] = retry
    again = retry.get("response") or {}
    record["checks"]["retry_returns_same_update_id"] = retry["outcome"] == TXN_COMMITTED \
        and again.get("duplicate") is True and again.get("update_id") == response.get("update_id")

    probe = search_health(send_request(token))
    record["search_for_new_doc"] = probe
    record["checks"]["committed_doc_searchable"] = probe["ok"] and doc_id in probe["doc_ids"]

    final = send_status()
    end = status_summary(final)
    record["final_status"] = final
    record["checks"]["final_all_in_sync"] = end["in_sync"] and not end["down"] and not end["behind"]
    display_status(final)

    passed = all(record["checks"].values())
    record["client_verification_passed"] = passed
    print_checks(record["checks"])
    if not passed:
        print("RESULT: not verified. Inspect logs/gateway.log and the restarted node's log.")
    write_evidence(evidence_file, record)
    return 0 if passed else 1


def display_error(response):
    """Print errors returned by the gateway. True if one was present."""
    if response is None:
        return True  # A detailed connection/protocol error was already logged.
    if "error" in response:
        print(f"\nServer Error ({response.get('error_type', 'unknown')}): {response['error']}")
        return True
    return False


def display_results(response):
    """Display the ranked search matches without altering search results."""
    if display_error(response):
        return
    results = response.get("results")
    if not isinstance(results, list):
        log.error("Gateway search response has no valid results list.")
        return

    print("\nSearch Results")
    print("--------------")
    if not results:
        print("No matching documents found.")
    for number, result in enumerate(results, start=1):
        if not isinstance(result, dict):
            log.error("Invalid result at position %d: %r", number, result)
            continue
        print(f"{number}. {result.get('title', 'Untitled')}")
        print(f"   Document ID: {result.get('doc_id', 'Unknown')}")
        print(f"   Score: {result.get('score', 0)}")
    display_search_health(response)


def search_health(response):
    """M5: read the optional failover fields of a search reply.

    served_by maps partition k (doc_id % 3) to the node that answered it, for
    example {"1": "replica-8011"} when shard 8002 was down. degraded=True means
    some partition had no live shard or replica, so results may be incomplete.
    Gateways without these fields give served_by={} and degraded=None.
    """
    if not isinstance(response, dict) or not isinstance(response.get("results"), list) \
            or "error" in response:
        return {"ok": False, "doc_ids": [], "degraded": None, "served_by": {}, "failover_partitions": []}
    served_by = response.get("served_by") if isinstance(response.get("served_by"), dict) else {}
    degraded = response.get("degraded") if isinstance(response.get("degraded"), bool) else None
    failover = sorted(k for k, node in served_by.items()
                      if isinstance(node, str) and node.startswith("replica"))
    doc_ids = [r.get("doc_id") for r in response["results"] if isinstance(r, dict)]
    return {"ok": True, "doc_ids": doc_ids, "degraded": degraded, "served_by": served_by,
            "failover_partitions": failover}


def display_search_health(response):
    """Print which node served each partition and warn about incomplete results."""
    health = search_health(response)
    if health["served_by"]:
        print("\nServed by (partition = doc_id % 3):")
        for k, node in sorted(health["served_by"].items()):
            note = "  <- failover to a full replica" if k in health["failover_partitions"] else ""
            print(f"  partition {k}: {node}{note}")
    if health["degraded"]:
        print("WARNING: degraded search - a partition had no live shard or replica; "
              "results may be incomplete.")


def display_members(members, heading):
    """Display acknowledgments and digest summaries for one node group."""
    print(f"\n{heading}:")
    if not isinstance(members, dict):
        print("  No node status available.")
        return
    for port, info in sorted(members.items()):
        if not isinstance(info, dict):
            print(f"  {port}: invalid response")
            continue
        status = info.get("status", "unknown")
        details = [f"status={status}"]
        for key in ("doc_count", "digest", "next_update_id", "events_received"):
            if info.get(key) is not None:
                details.append(f"{key}={info[key]}")
        if info.get("error"):
            details.append(f"error={info['error']}")
        print(f"  {port}: " + ", ".join(details))


def display_update_result(response):
    """Summarize the gateway's group multicast and pub-sub outcome."""
    if display_error(response):
        return
    if response.get("msg_type") != "update_result":
        log.error("Unexpected update response: %s", response)
        return
    print("\nIndex Update Result")
    print("-------------------")
    print("Update ID:", response.get("update_id", "Unknown"))
    print("Owner shard port:", response.get("owner_shard", "Unknown"))
    display_members(response.get("shards"), "Index shards (group communication)")
    display_members(response.get("replicas"), "Replicas (group communication)")
    print("\nPub-sub event delivered to:", response.get("event_delivered_to", "Unknown"), "subscriber(s)")
    print("All members synchronized:", "YES" if response.get("in_sync") else "NO")
    if "p2p_updated" in response:
        print("Peer-to-peer overlay updated:", "YES" if response["p2p_updated"] else "NO (no peers running)")
    print("Note: The broker's delivery count records successful sends, not durable receipt.")


def display_status(response):
    """Show each member's state and whether the gateway considers it in sync."""
    if display_error(response):
        return
    if response.get("msg_type") != "status_result":
        log.error("Unexpected status response: %s", response)
        return
    print("\nSynchronization Status")
    print("----------------------")
    display_members(response.get("shards"), "Index shards")
    display_members(response.get("replicas"), "Replicas")
    print("\nAll members synchronized:", "YES" if response.get("in_sync") else "NO")
    summary = status_summary(response)
    if summary["down"]:
        print("Members down (fault detected):", ", ".join(summary["down"]))
    if summary["behind"]:
        print(f"Members behind (next_update_id below {summary['expected_next']}, "
              f"waiting for replay):", ", ".join(summary["behind"]))


def status_summary(status):
    """M5: which members are down or behind, from a status_result reply.

    "behind" means a live member whose next_update_id is lower than the highest
    one reported, i.e. it missed updates (usually after a restart).
    """
    summary = {"valid": False, "down": [], "behind": [], "up": [], "expected_next": None,
               "in_sync": False, "replica_digests": {}}
    if not isinstance(status, dict) or status.get("msg_type") != "status_result":
        return summary
    members = {}
    for group in ("shards", "replicas"):
        if isinstance(status.get(group), dict):
            members.update(status[group])
    if len(members) != 6:
        return summary
    summary["valid"] = True
    summary["in_sync"] = status.get("in_sync") is True
    cursors = {}
    for port, info in members.items():
        if not isinstance(info, dict) or info.get("status") != "ack":
            summary["down"].append(str(port))
            continue
        summary["up"].append(str(port))
        if type(info.get("next_update_id")) is int:
            cursors[str(port)] = info["next_update_id"]
    if cursors:
        summary["expected_next"] = max(cursors.values())
        summary["behind"] = sorted(p for p, n in cursors.items() if n < summary["expected_next"])
    summary["down"].sort()
    summary["up"].sort()
    for port, info in (status.get("replicas") or {}).items():
        if isinstance(info, dict) and info.get("status") == "ack":
            summary["replica_digests"][str(port)] = info.get("digest")
    return summary


def path_text(path, owner):
    """Peers a lookup passed through, ending at the owner of the key."""
    ports = [f"{p['port']} (id {p['id']})" for p in path]
    if not path or path[-1]["id"] != owner["id"]:
        ports.append(f"{owner['port']} (id {owner['id']})")
    return " -> ".join(ports)


def display_p2p_search(response):
    """Show how each query word was routed through the ring, then the results."""
    if display_error(response):
        return
    if response.get("msg_type") != "p2p_search_result":
        log.error("Unexpected P2P search response: %s", response)
        return
    print(f"\nPeer-to-peer search (entry peer {response.get('entry_peer')})")
    for lookup in response.get("lookups", []):
        state = "found" if lookup.get("found") else "no such term"
        print(f"  '{lookup['word']}' key id {lookup['key_id']}: "
              f"{path_text(lookup['path'], lookup['owner'])}  ({state})")
    display_results({"results": response.get("results", [])})


def display_p2p_ring(response):
    """List the peers in ring order with their neighbours and key counts."""
    if display_error(response):
        return
    if response.get("msg_type") != "p2p_ring_result":
        log.error("Unexpected P2P ring response: %s", response)
        return
    members = response.get("members", [])
    print(f"\nPeer-to-peer ring ({len(members)} peers, clockwise, found through peer {response.get('entry_peer')})")
    print(f"  {'port':<6} {'id':<4} {'predecessor':<12} {'successor':<10} {'keys':<5} owned")
    for m in members:
        print(f"  {m['port']:<6} {m['id']:<4} {str(m['predecessor']):<12} {str(m['successor']):<10} "
              f"{m['keys_total']:<5} {m['keys_owned']}")


def interactive_menu(show_wire=False):
    """Give the user access to search, update, and status in one client."""
    print("===============================")
    print(" Distributed Search Engine M5")
    print("===============================")

    while True:
        print("\n1. Search documents")
        print("2. Add or update a document")
        print("3. Check synchronization status")
        print("4. Search through the peer-to-peer overlay")
        print("5. Show the peer-to-peer ring")
        print("6. Show coordination / elected leader status (M4)")
        print("7. Demonstrate conflicting document updates (M4)")
        print("8. Observe leader replacement (M4; crash the leader from another terminal)")
        print("9. Exit")
        print("10. Run a document transaction with safe retry (M5)")
        print("11. Demonstrate search failover (M5; stop one shard when asked)")
        print("12. Demonstrate recovery (M5; restart the stopped node when asked)")
        try:
            choice = input("Choose an option (1-12): ").strip()
            if choice == "1":
                display_results(send_request(input("Enter a search query: "), show_wire))
            elif choice == "2":
                id_text = input("Enter document ID (integer): ").strip()
                try:
                    doc_id = int(id_text)
                except ValueError:
                    log.error("Document ID must be an integer.")
                    continue
                title = input("Enter document title: ")
                body = input("Enter document body: ")
                display_update_result(send_update(doc_id, title, body, show_wire))
            elif choice == "3":
                display_status(send_status(show_wire))
            elif choice == "4":
                display_p2p_search(send_p2p_search(input("Enter a search query: "), show_wire))
            elif choice == "5":
                display_p2p_ring(send_p2p_ring(show_wire))
            elif choice == "6":
                display_coord_status(send_coord_status(show_wire))
            elif choice == "7":
                try:
                    doc_id = int(input("Enter document ID to update concurrently: ").strip())
                except ValueError:
                    log.error("Document ID must be an integer.")
                    continue
                demo_conflicting_updates(doc_id, show_wire)
            elif choice == "8":
                try:
                    seconds = float(input("Observe leader changes for how many seconds? ").strip())
                except ValueError:
                    log.error("Please enter a positive number of seconds.")
                    continue
                observe_leader_change(seconds)
            elif choice == "9":
                print("Client exited.")
                break
            elif choice == "10":
                try:
                    doc_id = int(input("Enter document ID (integer): ").strip())
                except ValueError:
                    log.error("Document ID must be an integer.")
                    continue
                title = input("Enter document title: ")
                body = input("Enter document body: ")
                display_txn_result(run_transaction(doc_id, title, body, show_wire=show_wire))
            elif choice == "11":
                demo_failover(input("Enter a search query: "), show_wire=show_wire)
            elif choice == "12":
                try:
                    doc_id = int(input("Enter document ID to write after recovery: ").strip())
                except ValueError:
                    log.error("Document ID must be an integer.")
                    continue
                demo_recovery(doc_id, show_wire=show_wire)
            else:
                print("Invalid option; choose 1 through 12.")
        except (EOFError, KeyboardInterrupt):
            print("\nClient exited.")
            break


def main():
    global HOST, PORT
    parser = argparse.ArgumentParser(description="Distributed search engine Milestone 5 client")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--search", metavar="QUERY", help="submit one search query and exit")
    action.add_argument("--update", nargs=3, metavar=("DOC_ID", "TITLE", "BODY"),
                        help="submit one document update and exit")
    action.add_argument("--status", action="store_true", help="show replica/shard status and exit")
    action.add_argument("--p2p-search", metavar="QUERY", help="search through the peer-to-peer overlay and exit")
    action.add_argument("--p2p-ring", action="store_true", help="show the peers in the overlay ring and exit")
    action.add_argument("--coord-status", action="store_true", help="show the elected leader and the lock status of the index nodes")
    action.add_argument("--demo-conflict", type=int, metavar="DOC_ID",
                        help="launch two independent clients to update the same document")
    action.add_argument("--observe-leader", type=float, metavar="SECONDS",
                        help="watch for a leader change (crash the leader from another terminal), then check search still works")
    action.add_argument("--txn", nargs=3, metavar=("DOC_ID", "TITLE", "BODY"),
                        help="M5: run one document transaction (commit/abort) with safe retry")
    action.add_argument("--demo-failover", metavar="QUERY",
                        help="M5: search, wait for a node to be stopped, check failover, try a transaction")
    action.add_argument("--demo-recovery", type=int, metavar="DOC_ID",
                        help="M5: wait for the stopped node to return, commit a transaction, retry it")
    parser.add_argument("--txn-id", metavar="ID",
                        help="M5: reuse this transaction id (to learn the outcome of an UNCERTAIN transaction)")
    parser.add_argument("--retries", type=int, default=2,
                        help="M5: extra attempts after an UNCERTAIN/NOT_SENT outcome (default: 2)")
    parser.add_argument("--timeout", type=float, metavar="SECONDS",
                        help=f"M5: seconds to wait for a transaction reply (default: {TXN_TIMEOUT_SECONDS})")
    parser.add_argument("--wait", type=float, metavar="SECONDS",
                        help="M5 demos: how long to wait for the failure/recovery (default: 60 / 90)")
    parser.add_argument("--demo-doc-id", type=int, default=16,
                        help="M5 --demo-failover: document written during the failure (default: 16)")
    parser.add_argument("--evidence-file", metavar="PATH",
                        help="save actual client-observed evidence as JSON "
                             "(--demo-conflict, --observe-leader, --txn, --demo-failover, --demo-recovery)")
    parser.add_argument("--result-json", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--gateway-host", default=HOST, help="gateway host (default: 127.0.0.1)")
    parser.add_argument("--gateway-port", type=int, default=PORT, help="gateway TCP port (default: 8000)")
    parser.add_argument("--show-wire", action="store_true",
                        help="show the Python dictionary, marshalled bytes, and unmarshalled result")
    args = parser.parse_args()
    HOST, PORT = args.gateway_host, args.gateway_port
    if not (1 <= PORT <= 65535):
        parser.error("--gateway-port must be between 1 and 65535")

    evidence_modes = (args.demo_conflict, args.observe_leader, args.txn,
                      args.demo_failover, args.demo_recovery)
    if args.evidence_file and all(mode is None for mode in evidence_modes):
        parser.error("--evidence-file requires --demo-conflict, --observe-leader, --txn, "
                     "--demo-failover or --demo-recovery")
    if args.txn_id is not None and args.txn is None:
        parser.error("--txn-id requires --txn")
    if args.retries < 0:
        parser.error("--retries must be 0 or more")
    if args.timeout is not None and args.timeout <= 0:
        parser.error("--timeout must be greater than zero")
    if args.wait is not None and args.wait <= 0:
        parser.error("--wait must be greater than zero")
    if args.result_json and args.update is None:
        parser.error("--result-json requires --update")
    if args.search is not None:
        response = send_request(args.search, args.show_wire)
        display_results(response)
        return 0 if response is not None and "error" not in response else 1
    if args.update is not None:
        try:
            doc_id = int(args.update[0])
        except ValueError:
            parser.error("DOC_ID must be an integer")
        response = send_update(doc_id, args.update[1], args.update[2], args.show_wire)
        display_update_result(response)
        if args.result_json:
            print("M4_RESULT_JSON=" + json.dumps(response))
        return 0 if response is not None and response.get("msg_type") == "update_result" \
            and "error" not in response else 1
    if args.status:
        response = send_status(args.show_wire)
        display_status(response)
        return 0 if response is not None and "error" not in response else 1
    if args.p2p_search is not None:
        response = send_p2p_search(args.p2p_search, args.show_wire)
        display_p2p_search(response)
        return 0 if response is not None and "error" not in response else 1
    if args.p2p_ring:
        response = send_p2p_ring(args.show_wire)
        display_p2p_ring(response)
        return 0 if response is not None and "error" not in response else 1
    if args.coord_status:
        response = send_coord_status(args.show_wire)
        display_coord_status(response)
        return 0 if response is not None and response.get("msg_type") == "coord_status_result" and "error" not in response else 1
    if args.demo_conflict is not None:
        return demo_conflicting_updates(args.demo_conflict, args.show_wire, args.evidence_file)
    if args.observe_leader is not None:
        return observe_leader_change(args.observe_leader, args.evidence_file)
    if args.txn is not None:
        try:
            doc_id = int(args.txn[0])
        except ValueError:
            parser.error("DOC_ID must be an integer")
        record = run_transaction(doc_id, args.txn[1], args.txn[2], txn_id=args.txn_id,
                                 retries=args.retries, show_wire=args.show_wire, timeout=args.timeout)
        display_txn_result(record)
        if args.evidence_file:
            write_evidence(args.evidence_file, dict(record, scenario="m5_transaction",
                                                    gateway=f"{HOST}:{PORT}"))
        return txn_exit_code(record["outcome"])
    if args.demo_failover is not None:
        return demo_failover(args.demo_failover, args.demo_doc_id, args.wait or 60,
                             evidence_file=args.evidence_file, show_wire=args.show_wire)
    if args.demo_recovery is not None:
        return demo_recovery(args.demo_recovery, args.wait or 90,
                             evidence_file=args.evidence_file, show_wire=args.show_wire)
    interactive_menu(args.show_wire)
    return 0


if __name__ == "__main__":
    sys.exit(main())