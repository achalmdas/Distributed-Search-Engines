"""
Web graph, PageRank and ads (runs inside the gateway process)
CECS 327 - Final demo

Keyword counting alone can't tell which of several matching pages matters
more, so the gateway also ranks pages by PageRank. Every document can carry a
"links" list (doc ids it points to). Together those links form a web graph.

    client -> gateway : {"request_id": "..", "msg_type": "web_graph"}
    gateway -> client : {"msg_type": "web_graph_result", "nodes": [...], "edges": [[1, 2], ...],
                         "ads": [...], "served_by": {"0": "index-8001", ...}, "degraded": false}

    client -> gateway : {"request_id": "..", "msg_type": "ranked_search", "query": "replication"}
    gateway -> client : {"msg_type": "ranked_search_result", "ads": [...], "results": [...],
                         "served_by": {...}, "degraded": false}

How a result is ranked:
    1. The shards do the keyword search, the same fan-out as a normal search
       (a backup copy answers for a shard that is down).
    2. The gateway asks each shard for its pages (and their links) to build the
       web graph, then runs PageRank on it (damping 0.85).
    3. final score = keyword matches x PageRank, where PageRank is scaled so an
       average page is 1.00. A page with fewer matches can still come first if
       many important pages link to it.

Ads are documents with "ad": true, a list of "keywords", an "advertiser" and a
"bid". They are added with the normal two-phase-commit write, so they are
replicated like any other page. An ad is shown above the results when a query
word is one of its keywords, highest bid first. Ads are not part of the web
graph and never appear in the ranked (organic) results.

Nothing is hard-coded: a page or ad added through txn_update is in the next
graph and the next ranking, because both are rebuilt from the live documents
on every request.
"""
import logging
import threading

from common.protocol import ProtocolError, request_reply

HOST = "127.0.0.1"
SHARD_PORTS = [8001, 8002, 8003]
REPLICA_PORTS = [8011, 8012, 8013]
TIMEOUT = 2.0
DAMPING = 0.85
ITERATIONS = 50
MAX_ADS = 2

log = logging.getLogger("ranking")
NETWORK_ERRORS = (OSError, ValueError, ConnectionError, ProtocolError)


# ------------------------------------------------------------ collect the pages
def _list_docs(port, clock):
    reply = request_reply(HOST, port, {"msg_type": "list_docs", "sender_id": "gateway-8000",
                                       "lamport_ts": clock.tick()}, TIMEOUT)
    clock.receive(reply.get("lamport_ts"))
    if not isinstance(reply.get("docs"), list):
        raise ValueError(f"no docs in reply from {port}: {reply.get('error')}")
    return reply["docs"]


def collect_docs(clock):
    """All live documents: each shard's own pages, or a backup copy's if the shard is down."""
    docs, served_by, lock = {}, {}, threading.Lock()

    def one_partition(partition, shard_port):
        try:
            found = _list_docs(shard_port, clock)
            source = f"index-{shard_port}"
        except NETWORK_ERRORS as error:
            log.warning("GRAPH shard %d down (%s), trying backup copies", shard_port, error)
            found, source = None, None
            for port in REPLICA_PORTS:
                try:
                    found = _list_docs(port, clock)
                    source = f"replica-{port}"
                    break
                except NETWORK_ERRORS:
                    continue
            if found is None:
                log.error("GRAPH partition %d: no shard or backup answered", partition)
                return
        own = [d for d in found if isinstance(d.get("doc_id"), int)
               and d["doc_id"] % len(SHARD_PORTS) == partition]
        with lock:
            for d in own:
                docs[d["doc_id"]] = d
            served_by[str(partition)] = source

    threads = [threading.Thread(target=one_partition, args=(k, p)) for k, p in enumerate(SHARD_PORTS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return docs, dict(sorted(served_by.items()))


# ------------------------------------------------------------ PageRank
def pagerank(pages):
    """pages: {doc_id: [linked doc ids]} -> {doc_id: score}, scores add up to 1."""
    ids = sorted(pages)
    n = len(ids)
    if n == 0:
        return {}
    out = {i: [j for j in dict.fromkeys(pages[i]) if j in pages and j != i] for i in ids}
    rank = {i: 1.0 / n for i in ids}
    for _ in range(ITERATIONS):
        dangling = sum(rank[i] for i in ids if not out[i])      # pages with no links share evenly
        new = {i: (1 - DAMPING) / n + DAMPING * dangling / n for i in ids}
        for i in ids:
            if out[i]:
                share = DAMPING * rank[i] / len(out[i])
                for j in out[i]:
                    new[j] += share
        rank = new
    return rank


def is_ad(doc):
    return doc.get("ad") is True


def build_graph(docs):
    pages = {i: [j for j in d.get("links", []) if isinstance(j, int)]
             for i, d in docs.items() if not is_ad(d)}
    pages = {i: [j for j in links if j in pages] for i, links in pages.items()}
    pr = pagerank(pages)
    n = len(pages)
    inbound = {i: 0 for i in pages}
    edges = []
    for i, links in sorted(pages.items()):
        for j in dict.fromkeys(links):
            if j != i:
                inbound[j] += 1
                edges.append([i, j])
    nodes = [{"doc_id": i, "title": docs[i]["title"], "pagerank": round(pr[i], 4),
              "importance": round(pr[i] * n, 2), "links_in": inbound[i], "links_out": len(set(pages[i]) - {i})}
             for i in sorted(pages)]
    ads = [_ad_view(d) for _, d in sorted(docs.items()) if is_ad(d)]
    return nodes, edges, ads, pr, n


def _ad_view(d):
    return {"doc_id": d["doc_id"], "title": d["title"], "body": d["body"],
            "advertiser": d.get("advertiser", ""), "bid": d.get("bid", 0),
            "keywords": [str(k).lower() for k in d.get("keywords", [])]}


# ------------------------------------------------------------ request handlers
def handle_graph(request, clock):
    docs, served_by = collect_docs(clock)
    nodes, edges, ads, _, _ = build_graph(docs)
    log.info("WEB GRAPH pages=%d links=%d ads=%d served_by=%s", len(nodes), len(edges), len(ads), served_by)
    return {"request_id": request.get("request_id"), "msg_type": "web_graph_result",
            "nodes": nodes, "edges": edges, "ads": ads, "served_by": served_by,
            "degraded": len(served_by) < len(SHARD_PORTS) or any(v.startswith("replica") for v in served_by.values())}


def handle_search(request, clock, keyword_search):
    """keyword_search(request) is the gateway's normal shard fan-out (with failover)."""
    query = request.get("query")
    if not isinstance(query, str) or not query.strip():
        return {"request_id": request.get("request_id"), "error": "query must be a non-empty string",
                "error_type": "invalid_request"}
    words = set(query.lower().split())

    hits = keyword_search({"request_id": request["request_id"], "query": query.strip()})
    docs, _ = collect_docs(clock)
    nodes, _, ads, pr, n = build_graph(docs)
    by_id = {node["doc_id"]: node for node in nodes}

    results = []
    for hit in hits["results"]:
        node = by_id.get(hit.get("doc_id"))
        if node is None:                       # an ad, or a page that is not in the graph
            continue
        importance = pr[node["doc_id"]] * n
        results.append({"doc_id": node["doc_id"], "title": node["title"],
                        "keyword_score": hit["score"], "importance": round(importance, 2),
                        "pagerank": node["pagerank"], "links_in": node["links_in"],
                        "score": round(hit["score"] * importance, 2)})
    results.sort(key=lambda r: (-r["score"], r["doc_id"]))

    keyword_order = [r["doc_id"] for r in sorted(results, key=lambda r: (-r["keyword_score"], r["doc_id"]))]
    matched_ads = [a for a in ads if words & set(a["keywords"])]
    matched_ads.sort(key=lambda a: (-float(a["bid"] or 0), a["doc_id"]))

    log.info("RANKED SEARCH query=%r results=%s keyword_only_order=%s ads=%s",
             query, [r["doc_id"] for r in results], keyword_order, [a["doc_id"] for a in matched_ads[:MAX_ADS]])
    return {"request_id": request.get("request_id"), "msg_type": "ranked_search_result",
            "query": query, "ads": matched_ads[:MAX_ADS], "results": results[:10],
            "keyword_only_order": keyword_order[:10],
            "served_by": hits.get("served_by", {}), "degraded": hits.get("degraded", False)}
