"""
Web UI for the search engine
CECS 327 - Final demo

A small web page that talks to the gateway (127.0.0.1:8000) with the same
newline-terminated JSON messages the terminal client uses. It has no
third-party dependencies (Python standard library only).

Run from the repository root, after the gateway and nodes are up:

    python3 webui/server.py            # then open http://127.0.0.1:8080

API (all JSON):
    GET  /api/search?q=...   -> gateway "ranked_search"
    GET  /api/graph          -> gateway "web_graph"
    GET  /api/status         -> gateway "status" + "coord_status"
    POST /api/publish        -> gateway "txn_update" (retried with the same txn_id if the
                                reply is lost, so it is applied at most once)
"""
import json
import os
import sys
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from common.logger import get_logger
from common.protocol import ProtocolError, request_reply

GATEWAY = ("127.0.0.1", 8000)
HOST, PORT = "127.0.0.1", int(os.environ.get("WEBUI_PORT", "8080"))
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
log = get_logger("webui-8080")

NETWORK_ERRORS = (OSError, ConnectionError, ProtocolError, ValueError)


def gateway(msg_type, timeout=10.0, **fields):
    message = {"request_id": f"web-{uuid.uuid4().hex[:8]}", "sender_id": "webui-8080", **fields}
    if msg_type:
        message["msg_type"] = msg_type
    try:
        return request_reply(*GATEWAY, message, timeout)
    except NETWORK_ERRORS as error:
        return {"error": f"gateway unreachable: {error}", "error_type": "gateway_down"}


def publish(body):
    """Build the document and run it as a transaction (txn_update)."""
    try:
        doc = {"doc_id": int(body["doc_id"]), "title": str(body["title"]).strip(),
               "body": str(body["body"]).strip()}
    except (KeyError, TypeError, ValueError):
        return {"error": "doc_id, title and body are required", "error_type": "invalid_request"}
    if body.get("ad"):
        doc["ad"] = True
        doc["advertiser"] = str(body.get("advertiser", "")).strip()
        doc["keywords"] = [k.strip().lower() for k in str(body.get("keywords", "")).split(",") if k.strip()]
        try:
            doc["bid"] = round(float(body.get("bid", 0)), 2)
        except (TypeError, ValueError):
            return {"error": "bid must be a number", "error_type": "invalid_request"}
        if not doc["keywords"]:
            return {"error": "an ad needs at least one keyword", "error_type": "invalid_request"}
    else:
        doc["links"] = sorted({int(x) for x in body.get("links", [])})

    txn_id = f"txn-{uuid.uuid4().hex[:8]}"
    log.info("PUBLISH %s doc_id=%d ad=%s", txn_id, doc["doc_id"], bool(doc.get("ad")))
    for attempt in (1, 2, 3):
        reply = gateway("txn_update", timeout=30.0, txn_id=txn_id, doc=doc)
        if reply.get("error_type") != "gateway_down":
            break
        log.warning("PUBLISH %s attempt %d: no reply, retrying with the same txn_id", txn_id, attempt)
    reply["txn_id"] = txn_id
    reply["doc"] = doc
    return reply


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, payload, content_type="application/json"):
        data = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path in ("/", "/index.html"):
            with open(PAGE, "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8")
        if url.path == "/api/search":
            q = parse_qs(url.query).get("q", [""])[0]
            return self._send(200, gateway("ranked_search", query=q))
        if url.path == "/api/graph":
            return self._send(200, gateway("web_graph"))
        if url.path == "/api/status":
            return self._send(200, {"members": gateway("status"), "coord": gateway("coord_status")})
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if urlparse(self.path).path != "/api/publish":
            return self._send(404, {"error": "not found"})
        try:
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, json.JSONDecodeError):
            return self._send(400, {"error": "invalid JSON"})
        self._send(200, publish(body))

    def log_message(self, fmt, *args):          # keep the terminal quiet; real events go to the log
        pass


def main():
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    log.info("Web UI on http://%s:%d (gateway %s:%d)", HOST, PORT, *GATEWAY)
    print(f"Open http://{HOST}:{PORT} in your browser")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()