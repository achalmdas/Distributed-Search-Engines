"""
Index Node  (Backend / Data Service)
CECS 327 - Distributed Search Engine, Milestone 2

This process plays three roles from the report:
  1. search shard - answers search requests from the gateway   (request-reply)
  2. replica      - applies index updates sent to the group and acks them
                                                                (group communication)
  3. subscriber   - listens to the broker topic "index.updates" (pub-sub)

Design:
  - one main thread accepts connections and puts them on a queue
  - k worker threads take connections off the queue and handle them
    (thread-pool request server, slide 25)
  - one extra thread stays connected to the broker as a subscriber
  - Locks protect the shared counter and the document store (slide 14)
  - every message received/sent is logged with a timestamp and its id

Run:
    python index_node/index_node.py            # listens on port 8001
    python index_node/index_node.py 8002       # second node on port 8002

Message formats (one JSON object per line, newline-terminated):
  search   gateway -> node : {"msg_type": "search", "request_id": "1", "query": "tcp"}
           node -> gateway : {"msg_type": "results", "request_id": "1",
                              "node_id": "index-8001",
                              "results": [{"doc_id": 6, "title": "...", "score": 2}]}
  update   gateway -> node : {"msg_type": "index_update", "update_id": 1, "ts": 1.0,
                              "doc": {"doc_id": 16, "title": "...", "body": "..."}}
           node -> gateway : {"msg_type": "ack", "update_id": 1, "node_id": "index-8001",
                              "doc_count": 16, "digest": "a1b2c3d4e5f6", "status": "applied",
                              "next_update_id": 2}
  status   coordinator -> node : {"msg_type": "status"}
           node -> coordinator : {"msg_type": "status_reply", "node_id": "index-8001",
                              "doc_count": 5, "digest": "...", "next_update_id": 2}
  event    broker -> node  : {"msg_type": "publish", "topic": "index.updates",
                              "payload": {... an index_update ...}}
  error    node -> gateway : {"msg_type": "error", "request_id": "1",
                              "error": "...", "error_type": "bad_request"}

Milestone 4 (coordination, see coordination.py):
  - every node keeps a Lamport clock; every reply and node-to-node message
    carries it as "lamport_ts", and log lines start with "[L=<n>]"
  - the nodes elect a leader with the Bully algorithm
  - the leader runs a centralized lock that protects shared/search_stats.json,
    which every shard updates after each search
"""

import hashlib
import json
import logging
import os
import queue
import re
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lamport          # Milestone 4: logical clock
import coordination     # Milestone 4: leader election + mutual exclusion

# ---------------------------------------------------------------- config
HOST = "127.0.0.1"                 # local only, like the other services
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8001
NODE_ID = f"index-{PORT}"
NUM_WORKERS = 4

BROKER_HOST = "127.0.0.1"
BROKER_PORT = 9000
TOPIC = "index.updates"
RECONNECT_SECONDS = 5

MAX_MESSAGE_BYTES = 1_000_000

# ---------------------------------------------------------------- logging

LOG_DIR = os.path.join(
    os.path.dirname(os.path.dirname(__file__)),
    "logs"
)

# Create the logs folder if it doesn't exist
os.makedirs(LOG_DIR, exist_ok=True)

# Each index node gets its own log file
LOG_FILE = os.path.join(
    LOG_DIR,
    f"{NODE_ID}.log"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)

log = logging.getLogger(NODE_ID)

# ---------------------------------------------------------------- shared state
DATA_FILE = os.path.join(os.path.dirname(__file__), "data", "documents.json")

with open(DATA_FILE) as f:
    ALL_DOCS = json.load(f)

# Determine which shard this process owns based on its port.
# 8001 -> shard 0
# 8002 -> shard 1
# 8003 -> shard 2
SHARD_ID = PORT - 8001
NUM_SHARDS = 3

DOCS = [
    doc for doc in ALL_DOCS
    if doc["doc_id"] % NUM_SHARDS == SHARD_ID
]

log.info(
    "Loaded shard %d with %d documents: %s",
    SHARD_ID,
    len(DOCS),
    [doc["doc_id"] for doc in DOCS]
)
 
requests_handled = 0
counter_lock = threading.Lock()      # protects requests_handled (critical section)

docs_lock = threading.Lock()         # protects DOCS, holdback, prepared and next_update_id
next_update_id = 1                   # the update we are waiting for (total order)
holdback = {}                        # update_id -> doc, updates that arrived early
prepared = {}                        # update_id -> doc (2PC; not searchable until commit)

work_queue = queue.Queue()           # main thread to worker threads


# ---------------------------------------------------------------- marshalling
def marshal(message):
    """dict -> bytes on the wire (JSON text, UTF-8, one line)."""
    return (json.dumps(message) + "\n").encode("utf-8")


def unmarshal(data):
    """bytes or text off the wire -> dict."""
    if isinstance(data, bytes):
        data = data.decode("utf-8")
    message = json.loads(data)
    if not isinstance(message, dict):
        raise ValueError("message must be a JSON object")
    return message


def read_message(conn):
    data = b""
    while not data.endswith(b"\n"):          # read until newline
        chunk = conn.recv(1024)
        if not chunk:
            break
        data += chunk
        if len(data) > MAX_MESSAGE_BYTES:
            raise ValueError("message too large")
    return unmarshal(data)


# ---------------------------------------------------------------- search
def score(query, doc):
    words = query.lower().split()
    text = re.findall(r"\w+", (doc["title"] + " " + doc["body"]).lower())  # counts how many times query words pop up in title or body
    return sum(text.count(w) for w in words)


def search(query):
    with docs_lock:                  # snapshot, so updates can keep arriving
        docs = list(DOCS)
    scored = [(score(query, d), d) for d in docs]
    scored = [(s, d) for s, d in scored if s > 0]
    scored.sort(key=lambda pair: pair[0], reverse=True)
    return [{"doc_id": d["doc_id"], "title": d["title"], "score": s}
            for s, d in scored[:10]]


# ---------------------------------------------------------------- index updates
def owns(doc):
    """True if this doc belongs to our shard (same rule used at startup)."""
    return doc["doc_id"] % NUM_SHARDS == SHARD_ID


def store_doc(doc):
    for i, existing in enumerate(DOCS):
        if existing["doc_id"] == doc["doc_id"]:
            DOCS[i] = doc
            return
    DOCS.append(doc)


def digest():
    """Short hash of our documents (ids AND contents, sorted by doc_id).
    Same algorithm as common/protocol.docs_digest, so the coordinator can
    compare a shard's digest with the replicas' digest for the same shard.
    Call with docs_lock held."""
    ordered = sorted(DOCS, key=lambda d: d["doc_id"])
    blob = json.dumps(ordered, sort_keys=True).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()[:12]


def apply_update(update):
    """
    Apply one index update and return what happened:
      applied   - it was next in line, so it and anything waiting went in
      buffered  - it arrived early, we hold it until its turn (total order)
      duplicate - we already have it, ignore it (reliable multicast resends)
      not_mine  - the doc belongs to another shard, so we only count it
    """
    global next_update_id
    update_id = update.get("update_id")
    doc = update.get("doc")
    if not isinstance(update_id, int) or not isinstance(doc, dict):
        raise ValueError("index_update needs an integer update_id and a doc")
    if not all(k in doc for k in ("doc_id", "title", "body")):
        raise ValueError("doc needs doc_id, title and body")

    with docs_lock:
        if update_id < next_update_id or update_id in holdback:
            return "duplicate"
        holdback[update_id] = doc
        status = "buffered"
        while next_update_id in holdback:
            ready = holdback.pop(next_update_id)
            if owns(ready):                       # every node keeps the order,
                store_doc(ready)                  # but only stores its own shard
            next_update_id += 1
            status = "applied"
        if status == "applied" and not owns(doc):
            status = "not_mine"
        return status


# ---------------------------------------------------------------- request handling
def handle_search(request):
    request_id = request.get("request_id")
    query = request.get("query")
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("request_id must be a non-empty string")
    if not isinstance(query, str) or not query:
        raise ValueError("query must be a non-empty string")

    coordination.record_search(query)   # shared stats file, written under the distributed lock
    return {
        "msg_type": "results",
        "request_id": request_id,
        "node_id": NODE_ID,
        "results": search(query),
    }


def handle_index_update(update):
    status = apply_update(update)
    with docs_lock:
        prepared.pop(update.get("update_id"), None)
        doc_count, doc_digest, next_id = len(DOCS), digest(), next_update_id
    log.info("UPDATE update_id=%s status=%s doc_count=%d digest=%s next_update_id=%d",
             update.get("update_id"), status, doc_count, doc_digest, next_id)

    return {
        "msg_type": "ack",
        "update_id": update.get("update_id"),
        "node_id": NODE_ID,
        "doc_count": doc_count,
        "digest": doc_digest,
        "status": status,
        "next_update_id": next_id,      # lets the coordinator replay what we missed
    }


def handle_prepare_update(request):
    """2PC prepare: accept the next update_id slot without applying to DOCS yet."""
    global prepared
    update_id = request.get("update_id")
    doc = request.get("doc")
    if not isinstance(update_id, int) or not isinstance(doc, dict):
        raise ValueError("prepare_update needs integer update_id and doc")
    with docs_lock:
        if update_id < next_update_id:
            log.info("PREPARE update_id=%d already committed; idempotent prepared", update_id)
            return {"msg_type": "prepared", "update_id": update_id, "txn_id": request.get("txn_id"),
                    "node_id": NODE_ID, "doc_count": len(DOCS), "digest": digest(),
                    "next_update_id": next_update_id}
        if update_id > next_update_id:
            log.warning("PREPARE NACK update_id=%d waiting for %d", update_id, next_update_id)
            return {"msg_type": "prepare_nack", "update_id": update_id, "txn_id": request.get("txn_id"),
                    "node_id": NODE_ID, "reason": "gap", "doc_count": len(DOCS),
                    "digest": digest(), "next_update_id": next_update_id}
        if prepared and update_id not in prepared:
            log.warning("PREPARE NACK update_id=%d busy with %s", update_id, list(prepared))
            return {"msg_type": "prepare_nack", "update_id": update_id, "txn_id": request.get("txn_id"),
                    "node_id": NODE_ID, "reason": "busy", "doc_count": len(DOCS),
                    "digest": digest(), "next_update_id": next_update_id}
        prepared = {update_id: doc}
        log.info("PREPARED update_id=%d doc_id=%s owns=%s", update_id, doc.get("doc_id"), owns(doc))
        return {"msg_type": "prepared", "update_id": update_id, "txn_id": request.get("txn_id"),
                "node_id": NODE_ID, "doc_count": len(DOCS), "digest": digest(),
                "next_update_id": next_update_id}


def handle_commit_update(request):
    """2PC commit: apply prepared doc (if this shard owns it) and advance the cursor."""
    global next_update_id, prepared
    update_id = request.get("update_id")
    if not isinstance(update_id, int):
        raise ValueError("commit_update needs integer update_id")
    with docs_lock:
        if update_id < next_update_id:
            log.info("COMMIT update_id=%d already applied; idempotent", update_id)
            return {"msg_type": "committed", "update_id": update_id, "txn_id": request.get("txn_id"),
                    "node_id": NODE_ID, "doc_count": len(DOCS), "digest": digest(),
                    "next_update_id": next_update_id}
        doc = prepared.pop(update_id, None)
        if doc is None:
            log.warning("COMMIT update_id=%d with nothing prepared", update_id)
            return {"msg_type": "error", "update_id": update_id, "node_id": NODE_ID,
                    "error": "nothing prepared", "next_update_id": next_update_id}
        if owns(doc):
            store_doc(doc)
        next_update_id = update_id + 1
        log.info("COMMITTED update_id=%d doc_id=%s owns=%s", update_id, doc.get("doc_id"), owns(doc))
        return {"msg_type": "committed", "update_id": update_id, "txn_id": request.get("txn_id"),
                "node_id": NODE_ID, "doc_count": len(DOCS), "digest": digest(),
                "next_update_id": next_update_id}


def handle_abort_update(request):
    """2PC abort: drop the prepared buffer; do not advance next_update_id."""
    global prepared
    update_id = request.get("update_id")
    with docs_lock:
        if isinstance(update_id, int) and update_id in prepared:
            prepared.pop(update_id)
            log.info("ABORTED update_id=%d", update_id)
        else:
            log.info("ABORT update_id=%s nothing prepared", update_id)
        return {"msg_type": "aborted", "update_id": update_id, "txn_id": request.get("txn_id"),
                "node_id": NODE_ID, "doc_count": len(DOCS), "digest": digest(),
                "next_update_id": next_update_id}


def handle_status():
    with docs_lock:
        return {"msg_type": "status_reply", "node_id": NODE_ID, "doc_count": len(DOCS),
                "digest": digest(), "next_update_id": next_update_id}


def handle(conn, addr):
    global requests_handled
    try:
        conn.settimeout(5)                        # a client that never finishes its message cannot block a worker
        request = read_message(conn)
        msg_type = request.get("msg_type", "search")   # no msg_type means search
        stamp = lamport.receive(request.get("lamport_ts"))
        quiet = msg_type == "heartbeat"                 # sent every second, not logged
        if not quiet:
            log.info("[L=%d] RECEIVED from %s: %s", stamp, addr, request)

        if msg_type in coordination.HANDLERS:
            response = coordination.handle(request)
        elif msg_type == "search":
            response = handle_search(request)
        elif msg_type == "index_update":
            response = handle_index_update(request)
        elif msg_type == "prepare_update":
            response = handle_prepare_update(request)
        elif msg_type == "commit_update":
            response = handle_commit_update(request)
        elif msg_type == "abort_update":
            response = handle_abort_update(request)
        elif msg_type == "status":
            response = handle_status()
        elif msg_type == "ping":
            response = {"msg_type": "pong", "node_id": NODE_ID}
        elif msg_type == "list_docs":
            # Final demo: the gateway builds the web graph (links) for PageRank
            with docs_lock:
                response = {"msg_type": "docs", "node_id": NODE_ID, "docs": list(DOCS)}
        else:
            raise ValueError(f"unknown msg_type: {msg_type}")

        response["lamport_ts"] = lamport.tick()
        conn.sendall(marshal(response))
        if not quiet:
            log.info("[L=%d] SENT to %s: %s", response["lamport_ts"], addr, response.get("msg_type"))

        with counter_lock:                        # critical section
            requests_handled += 1

    except Exception as e:
        log.error("Error handling %s: %s", addr, e)
        try:
            conn.sendall(marshal({"msg_type": "error",
                                  "node_id": NODE_ID,
                                  "error": str(e),
                                  "error_type": type(e).__name__,
                                  "lamport_ts": lamport.tick()}))
        except OSError:
            pass                                  # client already gone
    finally:
        conn.close()


def worker():
    while True:
        conn, addr = work_queue.get()  # worker thread loop so it can take requests
        try:
            handle(conn, addr)
        finally:
            work_queue.task_done()


# ---------------------------------------------------------------- pub-sub subscriber
def subscribe_once():
    """Connect to the broker, subscribe, then read events until it goes away."""
    with socket.create_connection((BROKER_HOST, BROKER_PORT), timeout=RECONNECT_SECONDS) as sock:
        sock.sendall(marshal({"msg_type": "subscribe", "topic": TOPIC, "node_id": NODE_ID}))
        log.info("SUBSCRIBED to topic %s at %s:%d", TOPIC, BROKER_HOST, BROKER_PORT)

        sock.settimeout(None)
        for line in sock.makefile("r"):
            if not line.strip():
                continue
            try:
                event = unmarshal(line)
                log.info("EVENT on %s: %s", event.get("topic", TOPIC), event)

                update = event.get("payload", event)
                if update.get("msg_type") == "index_update":
                    status = apply_update(update)  # ignores repeats from the multicast
                    log.info("EVENT update_id=%s status=%s", update.get("update_id"), status)
            except (ValueError, AttributeError) as e:   # bad event: skip it, stay subscribed
                log.warning("Ignoring bad event (%s): %r", e, line[:200])


def subscriber():
    """Keep trying to subscribe. The node still works if the broker is down."""
    warned = False
    while True:
        try:
            subscribe_once()
            warned = False
        except Exception as e:
            if not warned:
                log.warning("Broker unavailable (%s), retrying every %ds",
                            e, RECONNECT_SECONDS)
                warned = True
        time.sleep(RECONNECT_SECONDS)


# ---------------------------------------------------------------- main
def main():
    for _ in range(NUM_WORKERS):
        threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=subscriber, daemon=True).start()

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen()
    log.info("%s listening on %s:%d with %d workers", NODE_ID, HOST, PORT, NUM_WORKERS)
    coordination.start(PORT, log)                 # Milestone 4: elect a leader

    while True:                                   # main thread accept and enqueue
        conn, addr = server.accept()
        work_queue.put((conn, addr))


if __name__ == "__main__":
    main()