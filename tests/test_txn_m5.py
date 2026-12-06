"""
End-to-end transaction and fault-tolerance test (Milestone 5, gateway side).

Starts the broker, 3 index shards, 3 replicas and the gateway, then checks:
  1. a durable log left by an earlier run is not replayed into a fresh group
  2. a transaction commits (2PC prepare buffer + owner/replica quorum)
  3. retrying the same txn_id returns the stored result and applies nothing
  4. invalid transactions are rejected before anything changes
  5. quorum availability: a non-owner shard down still commits; the owning
     shard down aborts and leaves no searchable trace; search fails over
  6. retrying the aborted txn_id returns the same abort
  7. after 8002 restarts, the prepare phase replays what it missed and the
     next transaction commits with all members in sync
  8. after the gateway restarts, its durable log still deduplicates old
     txn_ids and still replays old updates to a member that is behind
  9. a commit record written just before a gateway crash is finished on
     restart when the client retries (in-doubt transaction)
 10. the real client demos (--demo-failover, --demo-recovery) pass every check

The gateway's durable log goes to a temporary file (GATEWAY_WAL_PATH), so the
log in logs/ is not touched. Stop run_all first: ports 8000-8003, 8011-8013
and 9000 must be free.

Run from the repo root:
    python3 tests/test_txn_m5.py
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from common.protocol import make_message, request_reply

WAL = os.path.join(tempfile.mkdtemp(prefix="m5-wal-"), "gateway_wal.jsonl")
ENV = dict(os.environ, GATEWAY_WAL_PATH=WAL)
SHARDS, REPLICAS = (8001, 8002, 8003), (8011, 8012, 8013)
MEMBERS = SHARDS + REPLICAS
procs = {}


def start(key, *args):
    procs[key] = subprocess.Popen([sys.executable, *args], cwd=ROOT, env=ENV,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def stop(key):
    procs[key].kill()
    procs[key].wait()


def start_member(port):
    start(port, "index_node/index_node.py" if port in SHARDS else "replica/replica.py", str(port))


def answers(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


def wait_until(predicate, seconds=20, poll=0.25):
    deadline = time.time() + seconds
    while time.time() < deadline:
        try:
            if predicate():
                return True
        except (OSError, ValueError, KeyError):
            pass
        time.sleep(poll)
    return False


def start_gateway():
    start("gateway", "gateway/gateway.py")
    if not wait_until(lambda: answers(8000)):
        raise SystemExit("gateway did not start")


def gw(msg, timeout=40):
    return request_reply("127.0.0.1", 8000, {"request_id": str(uuid.uuid4()), **msg}, timeout)


def txn(doc_id, title, body, txn_id=None):
    return gw({"msg_type": "txn_update", "txn_id": txn_id or f"txn-{uuid.uuid4()}",
               "doc": {"doc_id": doc_id, "title": title, "body": body}})


def search(query):
    return gw({"query": query})


def ids(reply):
    return [r["doc_id"] for r in reply.get("results", [])]


def status():
    return gw({"msg_type": "status"})


def member_view(st):
    return {**st["shards"], **st["replicas"]}


def token(prefix):
    return f"{prefix}{uuid.uuid4().hex[:8]}"


def wal_records():
    with open(WAL, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def step(text):
    print(f"\n=== {text}")


def check(cond, text):
    print(("  PASS: " if cond else "  FAIL: ") + text)
    if not cond:
        raise SystemExit(1)


def committed(r, update_id=None):
    return (r.get("msg_type") == "txn_result" and r.get("outcome") == "committed"
            and (update_id is None or r.get("update_id") == update_id))


def run_client_demo(args, action, delay=4.0, timeout=150):
    """Run a client demo and do what the person would do (stop/restart a node) after `delay`."""
    demo = subprocess.Popen([sys.executable, "client/client.py", *args], cwd=ROOT,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(delay)
    action()
    try:
        out, _ = demo.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        demo.kill()
        out, _ = demo.communicate()
    return demo.returncode, out


def main():
    busy = [p for p in (8000, 9000) + MEMBERS if answers(p)]
    if busy:
        raise SystemExit(f"ports already in use: {busy}. Stop run_all (and other tests) first.")
    try:
        step("0. Leave a durable log from an 'earlier run' (plus a torn last line)")
        stale_doc = {"doc_id": 98, "title": "Stale", "body": "zzstaleword from an earlier run"}
        with open(WAL, "w", encoding="utf-8") as f:
            f.write(json.dumps({"kind": "update", "update_id": 1, "txn_id": "txn-stale",
                                "msg": make_message("index_update", update_id=1, doc=stale_doc)}) + "\n")
            f.write(json.dumps({"kind": "txn", "txn_id": "txn-stale",
                                "reply": {"msg_type": "txn_result", "txn_id": "txn-stale",
                                          "outcome": "committed", "update_id": 1}}) + "\n")
            f.write('{"kind": "upd')                       # crash in the middle of a write
        print(f"  durable log for this test: {WAL}")

        start("broker", "broker/broker.py")
        time.sleep(0.5)
        for p in MEMBERS:
            start_member(p)
        check(wait_until(lambda: all(answers(p) for p in MEMBERS)), "all 6 members are listening")
        wait_until(lambda: request_reply("127.0.0.1", 9000, make_message("broker_status"))
                   ["subscribers"].get("index.updates", 0) == 6, seconds=15)
        start_gateway()

        step("1. A fresh group does not get the earlier run's log replayed into it")
        check(ids(search("zzstaleword")) == [], "the stale document is not searchable")
        check(os.path.exists(WAL + ".prev"), "the old log was archived as .prev, not deleted")
        check(status()["in_sync"], "all members start in sync")

        step("2. A transaction commits (prepare buffer + quorum)")
        t1, w1 = f"txn-{uuid.uuid4()}", token("m5one")
        r = txn(16, "Raft", f"Leader election and log replication {w1}", t1)
        check(committed(r, 1), f"outcome committed with update_id 1 (got {r.get('outcome')}, {r.get('update_id')})")
        check(r.get("txn_id") == t1 and r.get("duplicate") is False, "reply echoes the txn_id, duplicate=false")
        check(r.get("votes") == {str(p): "yes" for p in MEMBERS}, "all 6 members voted yes in the prepare phase")
        check(r.get("quorum") == "owner+2/3", "reply reports the owner+replica quorum rule")
        check(r.get("in_sync") is True, "all members acked and digests match")
        s = search(w1)
        check(ids(s) == [16] and s["served_by"]["1"] == "index-8002", "doc 16 is searchable from its shard 8002")
        kinds = [(rec["kind"], rec.get("txn_id")) for rec in wal_records()]
        check(kinds == [("update", t1), ("txn", t1)], "commit record and result were written to the durable log")

        step("3. Retrying the same txn_id does not apply it again")
        before = {p: v["digest"] for p, v in member_view(status()).items()}
        r = txn(16, "Raft", f"Leader election and log replication {w1}", t1)
        check(committed(r, 1) and r.get("duplicate") is True, "stored result returned: duplicate=true, update_id 1")
        st = status()
        check({p: v["digest"] for p, v in member_view(st).items()} == before, "no member's digest changed")
        check(all(v["next_update_id"] == 2 for v in member_view(st).values()), "no update was sent to any member")
        t2, w2 = f"txn-{uuid.uuid4()}", token("m5two")
        r = txn(19, "Paxos", f"Consensus with proposers and acceptors {w2}", t2)
        check(committed(r, 2), "the next transaction gets update_id 2 (the retry used no id)")

        step("4. Invalid transactions are rejected before anything changes")
        r = gw({"msg_type": "txn_update", "doc": {"doc_id": 5, "title": "x", "body": "y"}})
        check(r.get("error_type") == "invalid_request", "missing txn_id -> invalid_request")
        r = gw({"msg_type": "txn_update", "txn_id": "txn-bad", "doc": {"doc_id": "5", "title": "x", "body": "y"}})
        check(r.get("error_type") == "invalid_request", "non-integer doc_id -> invalid_request")
        r = gw({"msg_type": "txn_update", "txn_id": "txn-bad", "doc": {"doc_id": 5, "title": " ", "body": "y"}})
        check(r.get("error_type") == "invalid_request", "empty title -> invalid_request")
        check(all(v["next_update_id"] == 3 for v in member_view(status()).values()), "nothing was applied")

        step("5a. Non-owner shard 8001 down: quorum still commits (owner is 8002 for doc 13)")
        stop(8001)
        st = status()
        check(st["shards"]["8001"]["status"] == "down", "the gateway detects that 8001 is down")
        t3a, w3a = f"txn-{uuid.uuid4()}", token("m5quorum")
        # doc 13 % 3 == 1 -> owner 8002; 8001 is not required for quorum
        r = txn(13, "Quorum Write", f"Commit while non-owner down {w3a}", t3a)
        check(committed(r, 3), f"committed with non-owner down (got {r.get('outcome')}, {r.get('update_id')})")
        check(r.get("votes", {}).get("8001") == "absent"
              and r.get("votes", {}).get("8002") == "yes"
              and sum(1 for p in REPLICAS if r.get("votes", {}).get(str(p)) == "yes") >= 2,
              "owner + replica quorum prepared; 8001 absent")
        check(r.get("in_sync") is False, "in_sync false while 8001 did not prepare")
        check(ids(search(w3a)) == [13], "quorum-committed document is searchable")

        step("5b. Owning shard 8002 down: transaction aborts, search fails over")
        stop(8002)
        st = status()
        check(st["shards"]["8002"]["status"] == "down", "the gateway detects that 8002 is down")
        before = {p: st["replicas"][p]["digest"] for p in st["replicas"]}
        t3, w3 = f"txn-{uuid.uuid4()}", token("m5three")
        # doc 22 -> owner shard 8002
        r = txn(22, "Gossip", f"Epidemic protocols spread state {w3}", t3)
        check(r.get("outcome") == "aborted" and "8002" in r.get("reason", ""), f"aborted: {r.get('reason')}")
        check(r.get("votes", {}).get("8002") == "absent", "owning shard 8002 was absent")
        check("update_id" not in r, "an aborted transaction has no update_id")
        st = status()
        check({p: st["replicas"][p]["digest"] for p in st["replicas"]} == before, "replica digests unchanged")
        check(all(v["next_update_id"] == 4 for p, v in member_view(st).items()
                  if p not in ("8001", "8002") and v.get("status") == "ack"),
              "no live prepared member advanced past the aborted txn")
        check(ids(search(w3)) == [], "the aborted document is not searchable")
        s = search(w1)
        check(ids(s) == [16] and s["served_by"]["1"].startswith("replica-") and s["degraded"] is False,
              f"doc 16 is still found, partition 1 served by {s['served_by'].get('1')}")

        step("6. Retrying the aborted txn_id returns the same decision")
        r = txn(22, "Gossip", f"Epidemic protocols spread state {w3}", t3)
        check(r.get("outcome") == "aborted" and r.get("duplicate") is True, "aborted, duplicate=true")

        step("7. 8001 and 8002 restart; prepare catches them up, then a transaction commits in sync")
        start_member(8001)
        start_member(8002)
        check(wait_until(lambda: answers(8001) and answers(8002)), "8001 and 8002 are listening again")
        st = status()
        check(st["shards"]["8002"]["next_update_id"] == 1, "8002 lost committed updates (in-memory state)")
        t4, w4 = f"txn-{uuid.uuid4()}", token("m5four")
        r = txn(25, "Vector Clocks", f"Causality between events {w4}", t4)
        check(committed(r, 4) and r.get("in_sync") is True, "committed as update_id 4 and all 6 members in sync")
        s = search(w1)
        check(ids(s) == [16] and s["served_by"]["1"] == "index-8002", "doc 16 is back on shard 8002 (replayed)")
        check(status()["in_sync"], "status: every member at the same update, digests match")

        step("8. The gateway restarts: its durable log still deduplicates and replays")
        stop(8013)
        w5 = token("m5five")
        r = gw({"msg_type": "update", "doc": {"doc_id": 28, "title": "Chord", "body": f"Finger tables {w5}"}})
        check(r.get("update_id") == 5 and r["replicas"]["8013"]["status"] == "failed",
              "a plain M2 update (update_id 5) is applied while replica 8013 is down")
        stop("gateway")
        start_gateway()
        start_member(8013)
        check(wait_until(lambda: answers(8013)), "replica 8013 restarted empty")
        r = txn(16, "Raft", f"Leader election and log replication {w1}", t1)
        check(committed(r, 1) and r.get("duplicate") is True, "txn 1 retried after the restart: duplicate, update_id 1")
        r = txn(22, "Gossip", f"Epidemic protocols spread state {w3}", t3)
        check(r.get("outcome") == "aborted" and r.get("duplicate") is True, "txn 3 retried after the restart: still aborted")
        t5, w6 = f"txn-{uuid.uuid4()}", token("m5six")
        r = txn(31, "Bully", f"Highest id wins {w6}", t5)
        check(committed(r, 6) and r.get("in_sync") is True,
              "new transaction commits as update_id 6; 8013 was replayed updates 1-5 from the durable log")
        check(ids(search(w5)) == [28] and status()["in_sync"], "the update from before the restart survived")

        step("9. A commit record written just before a gateway crash is finished on restart")
        stop("gateway")
        t6, w7 = f"txn-{uuid.uuid4()}", token("m5seven")
        doc = {"doc_id": 34, "title": "Two-Phase Commit", "body": f"Prepare then commit {w7}"}
        with open(WAL, "a", encoding="utf-8") as f:     # decided, but no member was told
            f.write(json.dumps({"kind": "update", "update_id": 7, "txn_id": t6,
                                "msg": make_message("index_update", update_id=7, doc=doc)}) + "\n")
        start_gateway()
        check(status()["in_sync"] is False, "status shows the members are one update behind the log")
        r = txn(34, doc["title"], doc["body"], t6)
        check(committed(r, 7) and r.get("duplicate") is True and r.get("in_sync") is True,
              "the retry finishes the in-doubt commit as update_id 7 on all members")
        check(ids(search(w7)) == [34], "the in-doubt document is searchable")
        r = txn(37, "Quorum", f"Majority intersection {token('m5eight')}")
        check(committed(r, 8), "the next transaction continues with update_id 8")

        step("10. The real client demos (John's --demo-failover and --demo-recovery)")
        code, out = run_client_demo(["--demo-failover", "load balancing", "--wait", "40"], lambda: stop(8002))
        print("  " + "\n  ".join(line for line in out.splitlines() if ": PASS" in line or ": FAIL" in line))
        check(code == 0, "client --demo-failover: every check passed")
        code, out = run_client_demo(["--demo-recovery", "16", "--wait", "60"], lambda: start_member(8002))
        print("  " + "\n  ".join(line for line in out.splitlines() if ": PASS" in line or ": FAIL" in line))
        check(code == 0, "client --demo-recovery: every check passed")

        print("\nALL M5 TRANSACTION TESTS PASSED")
    finally:
        for p in procs.values():
            p.kill()


if __name__ == "__main__":
    main()
