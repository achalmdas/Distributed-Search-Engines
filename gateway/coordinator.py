"""
Group coordinator (runs inside the gateway process)
CECS 327 - Milestone 2 / Milestone 4 / Milestone 5

Handles "update", "txn_update" and "status" requests from clients.

"update" (Milestone 2, kept as it was for the M2-M4 tests and demos):

  1. acquire the distributed lock from the elected index-node leader (M4)
  2. assign the next update_id (one coordinator = one total order)
  3. multicast the update to every member of the group: the 3 index shards
     (each stores only its own documents) and the 3 replicas (each stores
     all documents). Members ack; a member that is behind is sent the
     updates it missed, in order (reliable, totally ordered multicast)
  4. publish the same update as an event on topic "index.updates" (pub-sub)
  5. compare digests: replicas must match each other, and each shard must
     match the replicas' digest for that shard
  6. release the distributed lock

"txn_update" (Milestone 5): the same write as a two-phase-commit transaction,
using this coordinator as the transaction manager:

  1. if this txn_id was already decided, return the stored result with
     duplicate=true and change nothing (this makes client retries safe)
  2. acquire the distributed lock (no other write can interleave)
  3. PREPARE: catch up each member, then send prepare_update so the doc is
     buffered (not searchable). A member votes yes only if it answers prepared
  4. COMMIT if the owning shard and at least 2 of 3 replicas voted yes: write
     the commit record to the durable log, then send commit_update to every
     yes-voter. Members that did not prepare stay behind and catch up later
     via index_update replay. ABORT otherwise: send abort_update to prepared
     members so their buffers are cleared
  5. store the result under txn_id (memory and durable log), release the lock

  Writes favour availability (owner + replica quorum) over all-6 consistency;
  searches stay available through replica failover in gateway.py.

Durability (Milestone 5, see durable_log.py): every update and every
transaction outcome is written to logs/gateway_wal.jsonl before it is acted
on. On startup, recover_from_members() reloads that log and asks every live
member for its next_update_id, so a restarted gateway continues the sequence,
can still replay old updates to a member that is behind, and still answers a
retried txn_id with its original result. If every member answers and none has
applied anything, the whole group was restarted and the log belongs to an
earlier run: it is archived and a new log is started.

Client -> gateway:
    {"request_id": "..", "msg_type": "update", "doc": {"doc_id": 16, "title": "..", "body": ".."}}
    {"request_id": "..", "msg_type": "txn_update", "txn_id": "txn-..", "doc": {...}}
    {"request_id": "..", "msg_type": "status"}

Gateway -> client for a transaction:
    {"request_id": "..", "msg_type": "txn_result", "txn_id": "txn-..", "outcome": "committed",
     "update_id": 5, "duplicate": false, "votes": {"8001": "yes", ...},
     "shards": {...}, "replicas": {...}, "in_sync": true}
    {"request_id": "..", "msg_type": "txn_result", "txn_id": "txn-..", "outcome": "aborted",
     "reason": "members not ready: 8002", "duplicate": false, "votes": {"8002": "no", ...}}
"""
import logging
import threading

from common.protocol import ProtocolError, make_message, request_reply
import p2p_bridge   # Milestone 3: copy updates into the peer-to-peer overlay
import coord_bridge  # Milestone 4: distributed lock around index updates
from durable_log import DurableLog, LogWriteError  # Milestone 5: write-ahead log

HOST = "127.0.0.1"
SHARD_PORTS = [8001, 8002, 8003]
REPLICA_PORTS = [8011, 8012, 8013]
MEMBERS = SHARD_PORTS + REPLICA_PORTS
BROKER = ("127.0.0.1", 9000)
TOPIC = "index.updates"
TIMEOUT = 2.0
QUORUM_REPLICAS = 2   # majority of 3 full replicas
NETWORK_ERRORS = (OSError, ValueError, ConnectionError, ProtocolError)

log = logging.getLogger("coordinator")

_lock = threading.Lock()          # one update at a time = total order
_update_log = {}                  # update_id -> index_update message (reloaded from the WAL)
_next_update_id = 1               # next id to assign (may be recovered past members' watermark)
_next = {p: 1 for p in MEMBERS}   # next update_id each member still needs
_txns = {}                        # txn_id -> decided txn_result (without request_id)
_in_doubt = {}                    # txn_id -> update_id: commit record on disk, no stored result yet
_wal = DurableLog()


def _name(port):
    return f"index-{port}" if port in SHARD_PORTS else f"replica-{port}"


def _owner_shard(doc_id):
    return SHARD_PORTS[doc_id % len(SHARD_PORTS)]


def start_fresh():
    """Archive the durable log so this gateway starts a new history (gateway.py --fresh)."""
    with _lock:
        _wal.reset()


def recover_from_members():
    """Reload the durable log, then learn each member's cursor so update_ids are not reused."""
    global _next_update_id
    high_water = 0
    recovered = 0
    with _lock:
        updates, txns = {}, {}
        for record in _wal.load():
            if record.get("kind") == "update" and isinstance(record.get("update_id"), int) \
                    and isinstance(record.get("msg"), dict):
                updates[record["update_id"]] = record
            elif record.get("kind") == "txn" and isinstance(record.get("txn_id"), str) \
                    and isinstance(record.get("reply"), dict):
                txns[record["txn_id"]] = record["reply"]

        for port in MEMBERS:
            try:
                reply = request_reply(HOST, port, make_message("status"), TIMEOUT)
                nxt = reply.get("next_update_id", 1)
                if not isinstance(nxt, int) or nxt < 1:
                    continue
                _next[port] = nxt
                high_water = max(high_water, nxt - 1)
                recovered += 1
                log.info("RECOVER %s next_update_id=%d", _name(port), nxt)
            except NETWORK_ERRORS as error:
                log.warning("RECOVER %s unreachable: %s", _name(port), error)

        if (updates or txns) and recovered and high_water == 0:
            # Members keep their documents in memory. If every member that answered
            # has applied nothing, the group was restarted from the original data,
            # so the log describes an earlier run and must not be replayed into it.
            log.warning("WAL: %d member(s) answered and none has applied an update, so the log "
                        "(%d updates, %d transactions) is from an earlier run", recovered,
                        len(updates), len(txns))
            _wal.reset()
            updates, txns = {}, {}
        elif (updates or txns) and not recovered:
            log.warning("WAL: no member answered, keeping the log (%d updates); "
                        "start the gateway with --fresh to begin a new history", len(updates))

        _update_log.clear()
        _update_log.update({uid: rec["msg"] for uid, rec in updates.items()})
        _txns.clear()
        _txns.update(txns)
        _in_doubt.clear()
        _in_doubt.update({rec["txn_id"]: uid for uid, rec in updates.items()
                          if isinstance(rec.get("txn_id"), str) and rec["txn_id"] not in txns})
        wal_high = max(updates, default=0)
        _next_update_id = max(high_water, wal_high) + 1
        log.info("RECOVERED high_water=%d wal_updates=%d wal_txns=%d in_doubt=%d "
                 "next_update_id=%d from %d members", high_water, len(updates), len(txns),
                 len(_in_doubt), _next_update_id, recovered)


def _send_to_member(port, upto, result):
    """Bring one member up to update `upto`, sending missed updates in order."""
    reply, tries = None, 0
    while _next[port] <= upto and tries < 2 * upto + 2:
        tries += 1
        uid = _next[port]
        msg = _update_log.get(uid)
        if msg is None:
            log.error("GROUP %s needs update_id=%d which this gateway no longer has",
                      _name(port), uid)
            result[port] = {"status": "failed",
                            "error": f"update_id {uid} not in this gateway's log"}
            return
        try:
            log.info("GROUP SEND update_id=%d to %s", uid, _name(port))
            reply = request_reply(HOST, port, msg, TIMEOUT)
        except NETWORK_ERRORS as error:
            log.error("GROUP %s unreachable: %s", _name(port), error)
            result[port] = {"status": "failed", "error": str(error)}
            return
        if reply.get("msg_type") not in ("ack", "nack") or "next_update_id" not in reply:
            result[port] = {"status": "failed", "error": str(reply)}
            return
        log.info("GROUP %s from %s: update_id=%d status=%s digest=%s next_update_id=%d",
                 reply["msg_type"].upper(), _name(port), uid, reply.get("status", ""),
                 reply.get("digest"), reply["next_update_id"])
        # The member tells us what it needs next. If that is not uid+1 it is
        # behind (restarted or missed an update), so we replay from there.
        if reply["next_update_id"] <= uid:
            log.warning("GROUP %s is behind, replaying from update_id=%d", _name(port), reply["next_update_id"])
        _next[port] = reply["next_update_id"]
    if reply is not None and _next[port] > upto:
        result[port] = {"status": "ack", "digest": reply.get("digest"), "doc_count": reply.get("doc_count"),
                        "shard_digests": reply.get("shard_digests")}
    elif reply is None:
        result[port] = {"status": "ack"}        # nothing was needed
    else:
        result[port] = {"status": "failed", "error": "could not catch up"}


def _publish(update_id, msg):
    try:
        reply = request_reply(*BROKER, make_message("publish", topic=TOPIC, event_id=update_id, payload=msg), TIMEOUT)
        return reply.get("delivered", 0)
    except NETWORK_ERRORS as error:
        log.warning("PUBLISH failed (broker down?): %s", error)
        return 0


def _check_sync(result):
    """True only if every member acked and all digests agree."""
    if any(result.get(p, {}).get("status") != "ack" for p in MEMBERS):
        return False
    rep = [result[p] for p in REPLICA_PORTS]
    if any(not isinstance(r.get("shard_digests"), dict) for r in rep):
        return False
    if len({r.get("digest") for r in rep}) != 1:
        return False
    for k, port in enumerate(SHARD_PORTS):
        if any(r["shard_digests"].get(str(k)) != result[port].get("digest") for r in rep):
            return False
    return True


def _status_all():
    """Ask every member for its current state. Takes no lock."""
    result = {}
    for port in MEMBERS:
        try:
            r = request_reply(HOST, port, make_message("status"), TIMEOUT)
            result[port] = {"status": "ack", "doc_count": r.get("doc_count"), "digest": r.get("digest"),
                            "shard_digests": r.get("shard_digests"), "next_update_id": r.get("next_update_id"),
                            "events_received": r.get("events_received")}
        except NETWORK_ERRORS as error:
            result[port] = {"status": "down", "error": str(error)}
    return result


def _multicast_to_all(upto):
    """Bring every member up to update `upto` in parallel. Call with _lock held."""
    result, threads = {}, []
    for port in MEMBERS:
        t = threading.Thread(target=_send_to_member, args=(port, upto, result))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    return result


def _commit_locked(doc, holder, txn_id=None):
    """Assign the next update_id, make it durable, then multicast it. Call with _lock held.

    Raises LogWriteError (before any member is contacted) if the log cannot be written.
    """
    global _next_update_id
    update_id = _next_update_id
    msg = make_message("index_update", update_id=update_id, doc=doc)
    _wal.append({"kind": "update", "update_id": update_id, "txn_id": txn_id, "msg": msg})
    _next_update_id += 1
    _update_log[update_id] = msg
    log.info("UPDATE update_id=%d doc_id=%d title=%r lock=%s txn=%s -> multicast to %d members",
             update_id, doc["doc_id"], doc["title"], holder, txn_id, len(MEMBERS))

    result = _multicast_to_all(update_id)
    delivered = _publish(update_id, msg)
    p2p_updated = p2p_bridge.publish_doc(doc)      # Milestone 3: the ring gets the update too
    in_sync = _check_sync(result)
    acks = sum(1 for r in result.values() if r["status"] == "ack")
    log.info("GROUP RESULT update_id=%d acks=%d/%d in_sync=%s event_delivered_to=%d",
             update_id, acks, len(MEMBERS), in_sync, delivered)
    return update_id, result, delivered, p2p_updated, in_sync


def _members_view(result):
    def slim(port):
        r = dict(result.get(port, {"status": "failed"}))
        r.pop("shard_digests", None)
        return r
    return ({str(p): slim(p) for p in SHARD_PORTS}, {str(p): slim(p) for p in REPLICA_PORTS})


def handle_update(request, clock):
    doc = request.get("doc")
    if (not isinstance(doc, dict) or not isinstance(doc.get("doc_id"), int)
            or not isinstance(doc.get("title"), str) or not isinstance(doc.get("body"), str)):
        return {"request_id": request.get("request_id"), "error": "doc needs int doc_id, str title, str body",
                "error_type": "invalid_request"}
    # Acquire outside the local lock so concurrent client threads contend on the
    # elected leader (LOCK GRANTED / LOCK BUSY / queue) instead of only on _lock.
    holder = coord_bridge.acquire_lock(clock)
    if not holder:
        return {"request_id": request.get("request_id"),
                "error": "could not acquire distributed lock for index update",
                "error_type": "lock_unavailable"}
    try:
        with _lock:
            update_id, result, delivered, p2p_updated, in_sync = _commit_locked(doc, holder)
    finally:
        coord_bridge.release_lock(clock, holder)

    shards, replicas = _members_view(result)
    return {"request_id": request.get("request_id"), "msg_type": "update_result", "update_id": update_id,
            "owner_shard": SHARD_PORTS[doc["doc_id"] % len(SHARD_PORTS)],
            "shards": shards, "replicas": replicas,
            "event_delivered_to": delivered, "in_sync": in_sync, "p2p_updated": p2p_updated,
            "distributed_lock": True}


# ---------------------------------------------------------------- Milestone 5: transactions
def _valid_txn_doc(doc):
    return (isinstance(doc, dict) and type(doc.get("doc_id")) is int and doc["doc_id"] >= 0
            and isinstance(doc.get("title"), str) and doc["title"].strip() != ""
            and isinstance(doc.get("body"), str) and doc["body"].strip() != "")


def _prepare_member(port, txn_id, update_id, doc, votes, why):
    """Catch up, then prepare_update. votes[port] = yes|no|absent."""
    try:
        reply = request_reply(HOST, port, make_message("status"), TIMEOUT)
    except NETWORK_ERRORS as error:
        votes[port], why[port] = "absent", f"unreachable: {error}"
        return
    nxt = reply.get("next_update_id")
    if type(nxt) is not int or nxt < 1:
        votes[port], why[port] = "no", f"bad status reply: {reply}"
        return
    _next[port] = nxt                       # trust the member, not our old belief
    if nxt > update_id:
        votes[port], why[port] = "no", f"ahead of the gateway (next_update_id={nxt})"
        return
    if nxt < update_id:
        log.warning("PREPARE %s is behind (next_update_id=%d, gateway at %d), replaying",
                    _name(port), nxt, update_id)
        caught_up = {}
        _send_to_member(port, update_id - 1, caught_up)
        if caught_up.get(port, {}).get("status") != "ack" or _next[port] != update_id:
            votes[port] = "no"
            why[port] = f"could not catch up: {caught_up.get(port, {}).get('error', 'unknown')}"
            return
    try:
        prep = make_message("prepare_update", txn_id=txn_id, update_id=update_id, doc=doc)
        reply = request_reply(HOST, port, prep, TIMEOUT)
    except NETWORK_ERRORS as error:
        votes[port], why[port] = "absent", f"unreachable during prepare: {error}"
        return
    if reply.get("msg_type") == "prepared":
        votes[port] = "yes"
        log.info("TXN %s PREPARED on %s update_id=%d", txn_id, _name(port), update_id)
    else:
        votes[port] = "no"
        why[port] = reply.get("reason") or str(reply)
        log.warning("TXN %s PREPARE NACK on %s: %s", txn_id, _name(port), why[port])


def _prepare(txn_id, update_id, doc):
    """Run phase 1 on all members in parallel. Call with _lock held."""
    votes, why, threads = {}, {}, []
    for port in MEMBERS:
        t = threading.Thread(target=_prepare_member,
                             args=(port, txn_id, update_id, doc, votes, why))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    for port in MEMBERS:
        votes.setdefault(port, "absent")
        log.info("PREPARE %s votes %s%s", _name(port), votes[port].upper(),
                 f" ({why[port]})" if port in why else "")
    return votes, why


def _decide_phase(port, decision_msg, members_out):
    """Send commit_update or abort_update; retry commit once on failure."""
    tries = 2 if decision_msg["msg_type"] == "commit_update" else 1
    last_error = None
    for _ in range(tries):
        try:
            reply = request_reply(HOST, port, decision_msg, TIMEOUT)
            kind = reply.get("msg_type")
            if decision_msg["msg_type"] == "commit_update" and kind == "committed":
                _next[port] = reply.get("next_update_id", decision_msg["update_id"] + 1)
                members_out[port] = {
                    "status": "ack",
                    "digest": reply.get("digest"),
                    "doc_count": reply.get("doc_count"),
                    "shard_digests": reply.get("shard_digests"),
                }
                return
            if decision_msg["msg_type"] == "abort_update" and kind == "aborted":
                members_out[port] = {"status": "aborted"}
                return
            last_error = reply
        except NETWORK_ERRORS as error:
            last_error = str(error)
    members_out[port] = {"status": "failed", "error": str(last_error)}


def _fanout_decision(ports, decision_msg):
    """Send a commit/abort decision to the given ports in parallel."""
    members_out, threads = {}, []
    for port in ports:
        t = threading.Thread(target=_decide_phase, args=(port, decision_msg, members_out))
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    return members_out


def _quorum_ok(owner, votes):
    owner_yes = votes.get(owner) == "yes"
    replica_yes = sum(1 for p in REPLICA_PORTS if votes.get(p) == "yes")
    return owner_yes and replica_yes >= QUORUM_REPLICAS


def _abort_reason(owner, votes):
    if votes.get(owner) != "yes":
        return f"members not ready: {owner}"
    short = [str(p) for p in REPLICA_PORTS if votes.get(p) != "yes"]
    return "members not ready: " + ", ".join(short) if short else "quorum not met"


def _aborted(txn_id, reason, votes, why, owner=None):
    reply = {"msg_type": "txn_result", "txn_id": txn_id, "outcome": "aborted", "reason": reason,
             "duplicate": False, "votes": votes, "not_ready": why,
             "quorum": f"owner+{QUORUM_REPLICAS}/{len(REPLICA_PORTS)}"}
    if owner is not None:
        reply["owner_shard"] = owner
    return reply


def _run_txn(txn_id, doc, holder):
    """Two-phase commit with owner+replica quorum. Call with _lock held."""
    global _next_update_id
    update_id = _next_update_id
    owner = _owner_shard(doc["doc_id"])
    votes, why = _prepare(txn_id, update_id, doc)
    vote_view = {str(p): votes[p] for p in MEMBERS}
    prepared_ports = [p for p in MEMBERS if votes.get(p) == "yes"]

    if not _quorum_ok(owner, votes):
        reason = _abort_reason(owner, votes)
        if prepared_ports:
            _fanout_decision(prepared_ports,
                             make_message("abort_update", txn_id=txn_id, update_id=update_id))
        log.warning("TXN %s ABORT update_id=%d (%s) votes=%s", txn_id, update_id, reason, vote_view)
        return _aborted(txn_id, reason, vote_view,
                        {str(p): why.get(p, "") for p in MEMBERS if votes.get(p) != "yes"},
                        owner=owner)

    index_msg = make_message("index_update", update_id=update_id, doc=doc)
    try:
        _wal.append({"kind": "update", "update_id": update_id, "txn_id": txn_id, "msg": index_msg})
    except LogWriteError as error:
        if prepared_ports:
            _fanout_decision(prepared_ports,
                             make_message("abort_update", txn_id=txn_id, update_id=update_id))
        log.error("TXN %s ABORT: %s", txn_id, error)
        return _aborted(txn_id, f"gateway could not write its durable log: {error}", vote_view, {},
                        owner=owner)

    _update_log[update_id] = index_msg
    _next_update_id = update_id + 1
    log.info("TXN %s COMMIT update_id=%d owner=%s lock=%s -> commit_update to %d prepared",
             txn_id, update_id, owner, holder, len(prepared_ports))

    result = _fanout_decision(prepared_ports,
                              make_message("commit_update", txn_id=txn_id, update_id=update_id))
    for port in MEMBERS:
        if port not in result:
            result[port] = {"status": "failed", "error": "did not prepare"}

    delivered = _publish(update_id, index_msg)
    p2p_updated = p2p_bridge.publish_doc(doc)
    in_sync = _check_sync(result)
    shards, replicas = _members_view(result)
    log.info("TXN %s COMMITTED update_id=%d votes=%s in_sync=%s",
             txn_id, update_id, vote_view, in_sync)
    return {"msg_type": "txn_result", "txn_id": txn_id, "outcome": "committed", "update_id": update_id,
            "duplicate": False, "votes": vote_view, "owner_shard": owner,
            "shards": shards, "replicas": replicas, "in_sync": in_sync,
            "event_delivered_to": delivered, "p2p_updated": p2p_updated,
            "quorum": f"owner+{QUORUM_REPLICAS}/{len(REPLICA_PORTS)}"}


def _finish_in_doubt(txn_id):
    """The commit record is on disk but no result was stored (the gateway crashed
    mid-commit). The decision was commit, so finish it by replay. Call with _lock held."""
    update_id = _in_doubt.pop(txn_id)
    log.warning("TXN %s was committed as update_id=%d before a restart; finishing it by replay",
                txn_id, update_id)
    _multicast_to_all(_next_update_id - 1)
    result = _status_all()
    in_sync = _check_sync(result) and all(r.get("next_update_id") == _next_update_id
                                          for r in result.values())
    shards, replicas = _members_view(result)
    return {"msg_type": "txn_result", "txn_id": txn_id, "outcome": "committed", "update_id": update_id,
            "duplicate": True, "recovered_after_restart": True, "votes": {},
            "shards": shards, "replicas": replicas, "in_sync": in_sync}


def _remember(txn_id, reply):
    """Store the decision so a retry gets the same answer, also after a restart."""
    _txns[txn_id] = reply
    try:
        _wal.append({"kind": "txn", "txn_id": txn_id, "reply": reply})
    except LogWriteError as error:
        # Still answered from memory. After a restart a committed txn is found
        # through its commit record; an aborted one is presumed aborted.
        log.error("TXN %s result not written to the durable log: %s", txn_id, error)


def _stored_reply(txn_id, request_id):
    reply = _txns.get(txn_id)
    if reply is None:
        return None
    log.info("TXN %s DUPLICATE: returning stored outcome=%s update_id=%s", txn_id,
             reply.get("outcome"), reply.get("update_id"))
    return dict(reply, request_id=request_id, duplicate=True)


def handle_txn(request, clock):
    request_id = request.get("request_id")
    txn_id, doc = request.get("txn_id"), request.get("doc")
    if not isinstance(txn_id, str) or not txn_id.strip():
        return {"request_id": request_id, "error": "txn_id must be a non-empty string",
                "error_type": "invalid_request"}
    if not _valid_txn_doc(doc):
        return {"request_id": request_id,
                "error": "doc needs a non-negative int doc_id and non-empty str title and body",
                "error_type": "invalid_request"}

    with _lock:                                  # already decided: answer without the lock
        stored = _stored_reply(txn_id, request_id)
    if stored:
        return stored

    holder = coord_bridge.acquire_lock(clock)
    if not holder:
        return {"request_id": request_id,
                "error": "could not acquire distributed lock for the transaction",
                "error_type": "lock_unavailable"}
    try:
        with _lock:
            stored = _stored_reply(txn_id, request_id)   # decided while we waited for the lock
            if stored:
                return stored
            log.info("TXN %s BEGIN doc_id=%d lock=%s", txn_id, doc["doc_id"], holder)
            if txn_id in _in_doubt:
                reply = _finish_in_doubt(txn_id)
            else:
                reply = _run_txn(txn_id, doc, holder)
            _remember(txn_id, dict(reply, duplicate=False))
    finally:
        coord_bridge.release_lock(clock, holder)
    return dict(reply, request_id=request_id)


def handle_status(request):
    """Ask every member for its current state (changes nothing)."""
    result = _status_all()
    with _lock:
        expected = _next_update_id
    caught_up = all(r.get("next_update_id") == expected for r in result.values() if r["status"] == "ack")
    in_sync = _check_sync(result) and caught_up
    shards, replicas = _members_view(result)
    return {"request_id": request.get("request_id"), "msg_type": "status_result",
            "shards": shards, "replicas": replicas, "in_sync": in_sync}


def handle(request, clock):
    if request.get("msg_type") == "update":
        return handle_update(request, clock)
    if request.get("msg_type") == "txn_update":
        return handle_txn(request, clock)
    return handle_status(request)
