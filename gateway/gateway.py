"""
Main Server / Gateway
CECS 327 - Distributed Search Engine, Milestone 1

The gateway is the middle process in this communication path:

    Client (127.0.0.1:8000) -> Gateway -> Index Nodes (127.0.0.1:8001 - 8003)

Messages are newline-terminated JSON objects. The gateway validates each client
request, forwards it to the index node, and returns the node's response to the
client. Every received, forwarded, and returned message is logged.

Run from the repository root:

    python3 gateway/gateway.py            # reloads logs/gateway_wal.jsonl (Milestone 5)
    python3 gateway/gateway.py --fresh    # starts a new update history
"""

import json
import logging
import socket
import threading
import os
import sys
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import coordinator  # Milestone 2: update / replication / pub-sub coordinator
import p2p_bridge  # Milestone 3: peer-to-peer overlay
import coord_bridge  # Milestone 4: leader and lock status of the index nodes
import ranking  # Final demo: web graph, PageRank and ads

GATEWAY_HOST = "127.0.0.1"
GATEWAY_PORT = 8000

INDEX_NODES = [
    ("127.0.0.1", 8001),
    ("127.0.0.1", 8002),
    ("127.0.0.1", 8003),
]

# Milestone 5: replicas that answer for a shard that is down
REPLICA_NODES = [
    ("127.0.0.1", 8011),
    ("127.0.0.1", 8012),
    ("127.0.0.1", 8013),
]

SOCKET_TIMEOUT_SECONDS = 5
MAX_MESSAGE_BYTES = 1_000_000


LOG_DIR = os.path.join(
    os.path.dirname(os.path.dirname(__file__)),
    "logs"
)

os.makedirs(LOG_DIR, exist_ok=True)

LOG_FILE = os.path.join(
    LOG_DIR,
    "gateway.log"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)

log = logging.getLogger("gateway-8000")


class LamportClock:
    """Milestone 4: the gateway's logical clock (send/local: +1, receive: max + 1)."""

    def __init__(self):
        self.time = 0
        self.lock = threading.Lock()

    def tick(self):
        with self.lock:
            self.time += 1
            return self.time

    def receive(self, timestamp):
        with self.lock:
            if isinstance(timestamp, int) and not isinstance(timestamp, bool):
                self.time = max(self.time, timestamp)
            self.time += 1
            return self.time


clock = LamportClock()


class ClientRequestError(Exception):
    """Raised when the client sends an invalid request."""


class IndexNodeError(Exception):
    """Raised when the index node sends an invalid response."""


def receive_json_message(connection: socket.socket) -> dict[str, Any]:
    """Receive one newline-terminated JSON object from a TCP connection."""
    data = bytearray()

    while not data.endswith(b"\n"):
        chunk = connection.recv(4096)
        if not chunk:
            break

        data.extend(chunk)
        if len(data) > MAX_MESSAGE_BYTES:
            raise ValueError("message exceeds the maximum allowed size")

    if not data:
        raise ValueError("connection closed before a message was received")

    message = json.loads(data.decode("utf-8"))
    if not isinstance(message, dict):
        raise ValueError("message must be a JSON object")

    return message


def send_json_message(connection: socket.socket, message: dict[str, Any]) -> None:
    """Send one dictionary as newline-terminated JSON."""
    encoded_message = (json.dumps(message) + "\n").encode("utf-8")
    connection.sendall(encoded_message)


def validate_client_request(request: dict[str, Any]) -> dict[str, str]:
    """Validate and normalize the request expected from client/client.py."""
    request_id = request.get("request_id")
    query = request.get("query")

    if not isinstance(request_id, str) or not request_id.strip():
        raise ClientRequestError("request_id must be a non-empty string")

    if not isinstance(query, str) or not query.strip():
        raise ClientRequestError("query must be a non-empty string")

    return {"request_id": request_id, "query": query.strip()}


def validate_index_response(
    response: dict[str, Any], expected_request_id: str
) -> dict[str, Any]:
    """Ensure the backend response belongs to this request and is usable."""
    if response.get("request_id") != expected_request_id:
        raise IndexNodeError("index node returned a mismatched request_id")

    if "error" in response:
        raise IndexNodeError(str(response["error"]))

    if not isinstance(response.get("results"), list):
        raise IndexNodeError("index node response is missing a results list")

    return response


def query_index_node(
    request: dict[str, str],
    host: str,
    port: int
) -> dict[str, Any]:
    """Send a request to one index shard."""

    log.info(
        "FORWARD to index node %s:%d: %s",
        host,
        port,
        request,
    )

    with socket.create_connection(
        (host, port),
        timeout=SOCKET_TIMEOUT_SECONDS
    ) as index_socket:

        index_socket.settimeout(SOCKET_TIMEOUT_SECONDS)

        request = dict(request, lamport_ts=clock.tick())      # Milestone 4: logical timestamp
        send_json_message(index_socket, request)

        try:
            response = receive_json_message(index_socket)

        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
            raise IndexNodeError(
                f"index node {port} returned invalid JSON: {error}"
            ) from error

    clock.receive(response.get("lamport_ts"))
    log.info(
        "RECEIVED from index node %s:%d: %s",
        host,
        port,
        response,
    )

    return validate_index_response(
        response,
        request["request_id"]
    )

def query_all_index_nodes(request: dict[str, str], limit: int | None = 10) -> dict[str, Any]:
    """Query all index shards in parallel and merge their results (top `limit`, None = all)."""

    results = []
    threads = []
    served_by = {}
    lock = threading.Lock()

    def query_node(partition, host, port):
        try:
            response = query_index_node(
                request,
                host,
                port
            )

            with lock:
                results.extend(response["results"])
                served_by[str(partition)] = f"index-{port}"

        except Exception as error:
            log.error(
                "Shard %s:%d failed: %s",
                host,
                port,
                error
            )
            read_from_replica(partition, port)

    def read_from_replica(partition, shard_port):
        for host, port in REPLICA_NODES:
            try:
                response = query_index_node(
                    request,
                    host,
                    port
                )

            except Exception as error:
                log.error(
                    "FAILOVER replica %s:%d failed: %s",
                    host,
                    port,
                    error
                )
                continue

            # A replica holds every document, so keep only this shard's partition
            own_results = [
                result for result in response["results"]
                if isinstance(result.get("doc_id"), int)
                and result["doc_id"] % len(INDEX_NODES) == partition
            ]

            with lock:
                results.extend(own_results)
                served_by[str(partition)] = f"replica-{port}"

            log.warning(
                "FAILOVER partition %d: shard %d is down, served by replica %d",
                partition,
                shard_port,
                port
            )
            return

        log.error(
            "FAILOVER partition %d: no shard or replica answered",
            partition
        )

    # Start all shard requests at approximately the same time
    for partition, (host, port) in enumerate(INDEX_NODES):

        thread = threading.Thread(
            target=query_node,
            args=(partition, host, port)
        )

        thread.start()
        threads.append(thread)

    # Wait until all shards have answered
    for thread in threads:
        thread.join()

    # Sort combined results by score
    results.sort(
        key=lambda result: result.get("score", 0),
        reverse=True
    )

    # Return one combined response
    return {
        "request_id": request["request_id"],
        "results": results[:limit],
        "served_by": dict(sorted(served_by.items())),
        "degraded": len(served_by) < len(INDEX_NODES),
    }


def make_error_response(
    request_id: str | None, error: str, error_type: str
) -> dict[str, Any]:
    """Create a consistent error response that client.py can display."""
    return {
        "request_id": request_id,
        "error": error,
        "error_type": error_type,
    }


def handle_client(client_socket: socket.socket, client_address: tuple[str, int]) -> None:
    """Handle one client request and return one response."""
    request_id: str | None = None

    with client_socket:
        client_socket.settimeout(SOCKET_TIMEOUT_SECONDS)

        try:
            raw_request = receive_json_message(client_socket)
            stamp = clock.receive(raw_request.get("lamport_ts"))
            log.info("[L=%d] RECEIVED from client %s: %s", stamp, client_address, raw_request)

            if isinstance(raw_request.get("request_id"), str):
                request_id = raw_request["request_id"]

            if raw_request.get("msg_type") in ("update", "status", "txn_update"):
                # Milestone 2: group communication; M4: updates hold the distributed lock;
                # M5: txn_update runs 2PC with owner + replica-quorum commit
                response = coordinator.handle(raw_request, clock)
            elif raw_request.get("msg_type") in ("p2p_search", "p2p_ring"):
                # Milestone 3: lookup and search through the peer-to-peer overlay
                response = p2p_bridge.handle(raw_request)
            elif raw_request.get("msg_type") == "web_graph":
                # Final demo: pages and links (web graph) with their PageRank, plus the ads
                response = ranking.handle_graph(raw_request, clock)
            elif raw_request.get("msg_type") == "ranked_search":
                # Final demo: shard keyword search, re-ranked by keyword matches x PageRank, with ads
                if not isinstance(raw_request.get("request_id"), str) or not raw_request["request_id"].strip():
                    raise ClientRequestError("request_id must be a non-empty string")
                response = ranking.handle_search(
                    raw_request, clock, lambda req: query_all_index_nodes(req, limit=None))
            elif raw_request.get("msg_type") == "coord_status":
                # Milestone 4: elected leader and lock state of the index nodes
                response = coord_bridge.handle_status(raw_request, clock)
            else:
                request = validate_client_request(raw_request)
                request_id = request["request_id"]
                response = query_all_index_nodes(request)

        except ClientRequestError as error:
            log.warning("INVALID request from %s: %s", client_address, error)
            response = make_error_response(request_id, str(error), "invalid_request")

        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
            log.warning("MALFORMED message from %s: %s", client_address, error)
            response = make_error_response(
                request_id, "request must be valid newline-terminated JSON", "invalid_json"
            )

        except (socket.timeout, TimeoutError):
            log.error("TIMEOUT while processing request_id=%s", request_id)
            response = make_error_response(
                request_id, "index node timed out", "backend_timeout"
            )

        except ConnectionRefusedError:
            log.error("INDEX NODE unavailable")
            response = make_error_response(
                request_id, "index node is unavailable", "backend_unavailable"
            )

        except IndexNodeError as error:
            log.error("INVALID index node response for request_id=%s: %s", request_id, error)
            response = make_error_response(request_id, str(error), "backend_error")

        except OSError as error:
            log.error("NETWORK error for request_id=%s: %s", request_id, error)
            response = make_error_response(
                request_id, "network error while contacting index node", "network_error"
            )

        except Exception:
            log.exception("UNEXPECTED error for request_id=%s", request_id)
            response = make_error_response(
                request_id, "internal gateway error", "internal_error"
            )

        try:
            response["sender_id"] = "gateway-8000"               # Milestone 4: every reply is timestamped
            response["lamport_ts"] = clock.tick()
            send_json_message(client_socket, response)
            log.info("[L=%d] SENT to client %s: %s", response["lamport_ts"], client_address, response)
        except OSError as error:
            log.error("Could not send response to client %s: %s", client_address, error)


def main() -> None:
    """Start the gateway and accept client connections until interrupted."""
    if "--fresh" in sys.argv[1:]:
        # Milestone 5: forget the durable log of an earlier run (kept as .prev)
        coordinator.start_fresh()
    # Reload the durable log (M5) and continue update_ids past any live
    # members' watermarks after a restart.
    coordinator.recover_from_members()

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((GATEWAY_HOST, GATEWAY_PORT))
    server_socket.listen()

    log.info(
    "Gateway listening on %s:%d; forwarding to index nodes: %s",
    GATEWAY_HOST,
    GATEWAY_PORT,
    INDEX_NODES,
)

    try:
        while True:
            client_socket, client_address = server_socket.accept()
            threading.Thread(
                target=handle_client,
                args=(client_socket, client_address),
                daemon=True,
            ).start()
    except KeyboardInterrupt:
        log.info("Gateway shutting down")
    finally:
        server_socket.close()


if __name__ == "__main__":
    main()
