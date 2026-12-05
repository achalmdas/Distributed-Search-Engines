"""Milestone 5 client: transactions, safe retry, failover and recovery demos.

These are client unit tests. They use a mock gateway (patched functions or a
small local TCP server on a random port), so they do NOT prove that the real
gateway/backend implements commit, abort, deduplication or failover. That needs
the integrated run described in docs/M5_CLIENT_INTEGRATION.md.

Run from repository root: python3 tests/test_client_m5.py
"""
import io
import json
import os
import socket
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from client import client
from common.protocol import recv_msg, send_msg

SHARDS = ("8001", "8002", "8003")
REPLICAS = ("8011", "8012", "8013")


def committed(txn_id, update_id=5, duplicate=False, in_sync=True):
    return {"msg_type": "txn_result", "txn_id": txn_id, "outcome": "committed",
            "update_id": update_id, "duplicate": duplicate, "in_sync": in_sync,
            "shards": {p: {"status": "ack"} for p in SHARDS},
            "replicas": {p: {"status": "ack", "digest": "abc"} for p in REPLICAS}}


def aborted(txn_id, reason="member 8002 unreachable"):
    return {"msg_type": "txn_result", "txn_id": txn_id, "outcome": "aborted",
            "reason": reason, "duplicate": False, "votes": {"8001": "yes", "8002": "no"}}


def status(down=(), behind=(), next_id=5, digest="abc", in_sync=None):
    def member(port):
        if port in down:
            return {"status": "down", "error": "Connection refused"}
        info = {"status": "ack", "next_update_id": next_id - 1 if port in behind else next_id}
        if port in REPLICAS:
            info["digest"] = digest
        return info
    if in_sync is None:
        in_sync = not down and not behind
    return {"msg_type": "status_result", "in_sync": in_sync,
            "shards": {p: member(p) for p in SHARDS},
            "replicas": {p: member(p) for p in REPLICAS}}


def search(doc_ids, served_by=None, degraded=None):
    reply = {"request_id": "r", "results": [{"doc_id": d, "title": f"Doc {d}", "score": 1}
                                            for d in doc_ids]}
    if served_by is not None:
        reply["served_by"] = served_by
    if degraded is not None:
        reply["degraded"] = degraded
    return reply


def quiet():
    return redirect_stdout(io.StringIO())


class TransactionRequestTests(unittest.TestCase):
    def test_txn_request_format(self):
        with patch.object(client, "exchange_message", return_value=None) as exchange:
            request, _ = client.send_transaction(16, " Raft ", " Log replication ", "txn-1", show_wire=True)
        sent, show_wire = exchange.call_args.args
        self.assertIs(sent, request)
        self.assertEqual(sent["msg_type"], "txn_update")
        self.assertEqual(sent["txn_id"], "txn-1")
        self.assertEqual(sent["doc"], {"doc_id": 16, "title": "Raft", "body": "Log replication"})
        self.assertIn("request_id", sent)
        self.assertTrue(show_wire)
        self.assertTrue(exchange.call_args.kwargs["report_failure"])
        self.assertEqual(exchange.call_args.kwargs["timeout"], client.TXN_TIMEOUT_SECONDS)

    def test_invalid_txn_inputs_do_not_send(self):
        with patch.object(client, "exchange_message") as exchange:
            for args in ((-1, "t", "b", "x"), ("16", "t", "b", "x"), (True, "t", "b", "x"),
                         (16, " ", "b", "x"), (16, "t", "", "x"), (16, "t", "b", " ")):
                self.assertEqual(client.send_transaction(*args), (None, None))
        exchange.assert_not_called()

    def test_new_txn_ids_are_unique(self):
        ids = {client.new_txn_id() for _ in range(100)}
        self.assertEqual(len(ids), 100)
        self.assertTrue(all(i.startswith("txn-") for i in ids))


class FailureClassificationTests(unittest.TestCase):
    def test_refused_connection_is_not_sent(self):
        probe = socket.socket()
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()                                   # nothing listens on this port now
        with patch.object(client, "PORT", port):
            self.assertIsNone(client.send_status())     # M1-M4 behaviour unchanged
            failure = client.exchange_message({"request_id": "x", "msg_type": "status"},
                                              report_failure=True)
        self.assertEqual(failure["_client_failure"], client.FAILURE_NOT_SENT)

    def test_timeout_after_send_is_uncertain(self):
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]
        received, release = [], threading.Event()

        def silent_gateway():                            # reads the request, never replies
            conn, _ = server.accept()
            with conn:
                received.append(recv_msg(conn))
                release.wait(3)
            server.close()

        worker = threading.Thread(target=silent_gateway, daemon=True)
        worker.start()
        with patch.object(client, "PORT", port):
            failure = client.exchange_message({"request_id": "x", "msg_type": "txn_update"},
                                              report_failure=True, timeout=0.3)
        release.set()
        worker.join(3)
        self.assertEqual(received[0]["request_id"], "x")
        self.assertEqual(failure["_client_failure"], client.FAILURE_UNCERTAIN)

    def test_classify_every_outcome(self):
        t = "txn-1"
        cases = [
            (committed(t), client.TXN_COMMITTED),
            (committed(t, duplicate=True), client.TXN_COMMITTED),
            (aborted(t), client.TXN_ABORTED),
            (client.client_failure("uncertain", "timed out"), client.TXN_UNCERTAIN),
            (client.client_failure("not_sent", "refused"), client.TXN_NOT_SENT),
            ({"error": "could not acquire distributed lock", "error_type": "lock_unavailable"},
             client.TXN_REJECTED),
            ({"error": "query must be a non-empty string", "error_type": "invalid_request"},
             client.TXN_REJECTED),                       # a pre-M5 gateway treats it as a search
            ({"error": "internal gateway error", "error_type": "internal_error"},
             client.TXN_UNCERTAIN),                      # may have failed mid-commit
            (committed("txn-other"), client.TXN_INVALID),
            (dict(committed(t), update_id=None), client.TXN_INVALID),
            (dict(committed(t), outcome="maybe"), client.TXN_INVALID),
            ({"msg_type": "update_result", "update_id": 3}, client.TXN_INVALID),
            (None, client.TXN_INVALID),
        ]
        for reply, expected in cases:
            self.assertEqual(client.classify_txn(reply, t), expected, reply)


class SafeRetryTests(unittest.TestCase):
    def run_with(self, replies, **kwargs):
        sent = []

        def fake_exchange(request, show_wire=False, report_failure=False, timeout=None):
            sent.append(request)
            return replies[len(sent) - 1]
        with patch.object(client, "exchange_message", side_effect=fake_exchange), \
                patch.object(client.time, "sleep") as sleep, quiet():
            record = client.run_transaction(16, "Raft", "Body", txn_id="txn-7", **kwargs)
        return record, sent, sleep

    def test_lost_reply_is_retried_with_same_txn_id(self):
        record, sent, sleep = self.run_with([
            client.client_failure("uncertain", "timed out"),
            committed("txn-7", update_id=9, duplicate=True)])
        self.assertEqual(record["outcome"], client.TXN_COMMITTED)
        self.assertEqual(len(record["attempts"]), 2)
        self.assertEqual({r["txn_id"] for r in sent}, {"txn-7"})
        self.assertEqual(len({r["request_id"] for r in sent}), 2)   # new request_id per attempt
        sleep.assert_called_once()

    def test_definite_outcomes_are_not_retried(self):
        for reply in (aborted("txn-7"), committed("txn-7"),
                      {"error": "no lock", "error_type": "lock_unavailable"}):
            record, sent, _ = self.run_with([reply, committed("txn-7")])
            self.assertEqual(len(sent), 1, reply)

    def test_retries_exhausted_stays_uncertain(self):
        lost = client.client_failure("uncertain", "timed out")
        record, sent, _ = self.run_with([lost, lost, lost], retries=2)
        self.assertEqual(record["outcome"], client.TXN_UNCERTAIN)
        self.assertEqual(len(sent), 3)

    def test_rejection_after_lost_reply_is_still_uncertain(self):
        record, _, _ = self.run_with([client.client_failure("uncertain", "reset"),
                                      {"error": "no lock", "error_type": "lock_unavailable"}])
        self.assertEqual(record["outcome"], client.TXN_UNCERTAIN)
        self.assertIn("note", record)

    def test_not_sent_is_retried(self):
        record, sent, _ = self.run_with([client.client_failure("not_sent", "refused"),
                                         committed("txn-7")])
        self.assertEqual(record["outcome"], client.TXN_COMMITTED)
        self.assertEqual(len(sent), 2)

    def test_zero_retries(self):
        record, sent, _ = self.run_with([client.client_failure("uncertain", "x")], retries=0)
        self.assertEqual(len(sent), 1)
        self.assertEqual(record["outcome"], client.TXN_UNCERTAIN)

    def test_exit_codes(self):
        self.assertEqual(client.txn_exit_code(client.TXN_COMMITTED), 0)
        self.assertEqual(client.txn_exit_code(client.TXN_ABORTED), 2)
        self.assertEqual(client.txn_exit_code(client.TXN_REJECTED), 2)
        self.assertEqual(client.txn_exit_code(client.TXN_UNCERTAIN), 3)
        self.assertEqual(client.txn_exit_code(client.TXN_INVALID), 1)

    def test_display_explains_uncertain_and_duplicate(self):
        out = io.StringIO()
        with redirect_stdout(out):
            client.display_txn_result({"txn_id": "txn-7", "doc_id": 16, "outcome": client.TXN_UNCERTAIN,
                                       "attempts": [{}], "response": {}})
            client.display_txn_result({"txn_id": "txn-7", "doc_id": 16, "outcome": client.TXN_COMMITTED,
                                       "attempts": [{}], "response": committed("txn-7", duplicate=True)})
            client.display_txn_result({"txn_id": "txn-8", "outcome": client.TXN_ABORTED,
                                       "attempts": [{}], "response": aborted("txn-8")})
        text = out.getvalue()
        self.assertIn("MAY have committed", text)
        self.assertIn("--txn-id txn-7", text)
        self.assertIn("Duplicate: YES", text)
        self.assertIn("member 8002 unreachable", text)
        self.assertIn("8002=no", text)


class LiveTcpTransactionTest(unittest.TestCase):
    def test_txn_over_tcp_with_lamport(self):
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]
        captured = []

        def fake_gateway():
            conn, _ = server.accept()
            with conn:
                req = recv_msg(conn)
                captured.append(req)
                send_msg(conn, dict(committed(req["txn_id"], update_id=4), request_id=req["request_id"],
                                    sender_id="gateway-8000", lamport_ts=30))
            server.close()

        worker = threading.Thread(target=fake_gateway, daemon=True)
        worker.start()
        with patch.object(client, "PORT", port), patch.object(client, "CLOCK", client.LamportClock()), quiet():
            record = client.run_transaction(16, "Raft", "Body")
            clock_after = client.CLOCK.read()
        worker.join(3)
        self.assertEqual(record["outcome"], client.TXN_COMMITTED)
        self.assertEqual(captured[0]["txn_id"], record["txn_id"])
        self.assertEqual(captured[0]["lamport_ts"], 1)
        self.assertEqual(captured[0]["sender_id"], client.CLIENT_ID)
        self.assertEqual(clock_after, 31)


class SearchAndStatusDisplayTests(unittest.TestCase):
    def test_old_search_reply_displays_as_before(self):
        out = io.StringIO()
        with redirect_stdout(out):
            client.display_results(search([10, 14]))
        self.assertNotIn("Served by", out.getvalue())
        self.assertNotIn("degraded", out.getvalue())
        health = client.search_health(search([10, 14]))
        self.assertEqual(health["served_by"], {})
        self.assertIsNone(health["degraded"])

    def test_failover_fields_displayed(self):
        reply = search([10, 14], served_by={"0": "index-8001", "1": "replica-8011", "2": "index-8003"},
                       degraded=False)
        out = io.StringIO()
        with redirect_stdout(out):
            client.display_results(reply)
        self.assertIn("partition 1: replica-8011  <- failover", out.getvalue())
        self.assertEqual(client.search_health(reply)["failover_partitions"], ["1"])
        out = io.StringIO()
        with redirect_stdout(out):
            client.display_results(search([14], degraded=True))
        self.assertIn("WARNING: degraded search", out.getvalue())

    def test_status_summary_down_and_behind(self):
        s = client.status_summary(status(down=("8002",), behind=("8013",), next_id=7))
        self.assertTrue(s["valid"])
        self.assertEqual(s["down"], ["8002"])
        self.assertEqual(s["behind"], ["8013"])
        self.assertEqual(s["expected_next"], 7)
        self.assertFalse(s["valid"] and client.status_summary({"msg_type": "x"})["valid"])
        out = io.StringIO()
        with redirect_stdout(out):
            client.display_status(status(down=("8002",)))
        self.assertIn("Members down (fault detected): 8002", out.getvalue())

    def test_restart_command(self):
        self.assertEqual(client.restart_command("8002"), "python index_node/index_node.py 8002")
        self.assertEqual(client.restart_command("8013"), "python replica/replica.py 8013")


class DemoTests(unittest.TestCase):
    def test_failover_demo_passes_with_replica_failover_and_clean_abort(self):
        statuses = [status(), status(down=("8002",)), status(down=("8002",))]
        searches = [search([10, 14], {"0": "index-8001", "1": "index-8002", "2": "index-8003"}, False),
                    search([10, 14], {"0": "index-8001", "1": "replica-8011", "2": "index-8003"}, False),
                    search([])]                                   # the aborted token is not found
        txn = {"txn_id": "txn-1", "outcome": client.TXN_ABORTED, "attempts": [{}],
               "response": aborted("txn-1")}
        with tempfile.TemporaryDirectory() as d:
            path = str(Path(d) / "failover.json")
            with patch.object(client, "send_status", side_effect=statuses), \
                    patch.object(client, "send_request", side_effect=searches), \
                    patch.object(client, "run_transaction", return_value=txn), \
                    patch.object(client.time, "sleep"), quiet():
                result = client.demo_failover("load balancing", evidence_file=path)
            report = json.loads(Path(path).read_text())
        self.assertEqual(result, 0, report["checks"])
        self.assertTrue(report["client_verification_passed"])
        self.assertEqual(report["failed_members"], ["8002"])
        self.assertTrue(report["checks"]["aborted_txn_left_no_trace"])

    def test_failover_demo_fails_on_partial_results(self):
        statuses = [status(), status(down=("8002",)), status(down=("8002",))]
        searches = [search([10, 14]), search([14]), search([])]       # today's gateway: doc 10 lost
        txn = {"txn_id": "t", "outcome": client.TXN_ABORTED, "attempts": [{}], "response": aborted("t")}
        with patch.object(client, "send_status", side_effect=statuses), \
                patch.object(client, "send_request", side_effect=searches), \
                patch.object(client, "run_transaction", return_value=txn), \
                patch.object(client.time, "sleep"), quiet():
            self.assertEqual(client.demo_failover("load balancing"), 1)

    def test_failover_demo_stops_when_baseline_already_down(self):
        with patch.object(client, "send_status", return_value=status(down=("8003",))), \
                patch.object(client, "send_request") as query, quiet():
            self.assertEqual(client.demo_failover("x"), 1)
        query.assert_not_called()

    def test_failover_demo_times_out_without_a_failure(self):
        with patch.object(client, "send_status", return_value=status()), \
                patch.object(client, "send_request", return_value=search([1])), \
                patch.object(client, "run_transaction") as txn, \
                patch.object(client.time, "monotonic", side_effect=[0, 100]), \
                patch.object(client.time, "sleep"), quiet():
            self.assertEqual(client.demo_failover("x", wait_seconds=5), 1)
        txn.assert_not_called()

    def test_recovery_demo_passes_with_duplicate_retry(self):
        statuses = [status(down=("8002",)), status(behind=("8002",)), status(next_id=8)]
        first = {"txn_id": "txn-2", "outcome": client.TXN_COMMITTED, "attempts": [{}],
                 "response": committed("txn-2", update_id=7)}
        again = {"txn_id": "txn-2", "outcome": client.TXN_COMMITTED, "attempts": [{}],
                 "response": committed("txn-2", update_id=7, duplicate=True)}
        with tempfile.TemporaryDirectory() as d:
            path = str(Path(d) / "recovery.json")
            with patch.object(client, "send_status", side_effect=statuses), \
                    patch.object(client, "send_request", return_value=search([16])), \
                    patch.object(client, "run_transaction", side_effect=[first, again]) as txn, \
                    patch.object(client.time, "sleep"), quiet():
                result = client.demo_recovery(16, evidence_file=path)
            report = json.loads(Path(path).read_text())
        self.assertEqual(result, 0, report["checks"])
        self.assertEqual(report["members_behind_before_write"], ["8002"])
        self.assertEqual(txn.call_args_list[1].kwargs["txn_id"], "txn-2")

    def test_recovery_demo_fails_if_retry_creates_new_update(self):
        statuses = [status(down=("8002",)), status(), status(next_id=9)]
        first = {"txn_id": "t", "outcome": client.TXN_COMMITTED, "attempts": [{}],
                 "response": committed("t", update_id=7)}
        again = {"txn_id": "t", "outcome": client.TXN_COMMITTED, "attempts": [{}],
                 "response": committed("t", update_id=8)}           # no dedup: applied twice
        with patch.object(client, "send_status", side_effect=statuses), \
                patch.object(client, "send_request", return_value=search([16])), \
                patch.object(client, "run_transaction", side_effect=[first, again]), \
                patch.object(client.time, "sleep"), quiet():
            self.assertEqual(client.demo_recovery(16), 1)


class CommandLineTests(unittest.TestCase):
    def run_main(self, argv):
        with patch.object(sys, "argv", ["client.py", *argv]):
            return client.main()

    def test_txn_command_uses_options(self):
        record = {"txn_id": "txn-9", "doc_id": 16, "outcome": client.TXN_ABORTED, "attempts": [{}],
                  "response": aborted("txn-9")}
        with patch.object(client, "run_transaction", return_value=record) as run, quiet():
            code = self.run_main(["--txn", "16", "Raft", "Body", "--txn-id", "txn-9",
                                  "--retries", "1", "--timeout", "5"])
        self.assertEqual(code, 2)
        self.assertEqual(run.call_args.kwargs["txn_id"], "txn-9")
        self.assertEqual(run.call_args.kwargs["retries"], 1)
        self.assertEqual(run.call_args.kwargs["timeout"], 5.0)

    def test_option_errors(self):
        for argv in (["--txn-id", "x", "--search", "q"], ["--txn", "x", "t", "b"],
                     ["--status", "--evidence-file", "e.json"], ["--txn", "1", "t", "b", "--retries", "-1"]):
            with self.assertRaises(SystemExit), redirect_stdout(io.StringIO()), \
                    patch.object(sys, "stderr", io.StringIO()):
                self.run_main(argv)


if __name__ == "__main__":
    unittest.main()
