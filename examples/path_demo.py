#!/usr/bin/env python3
"""Executable example for the path-verification API.

Start the service first, for example with Docker Compose:

    docker compose up --build -d

then run this example:

    python3 examples/path_demo.py                 # http://localhost:8000
    python3 examples/path_demo.py http://host:8000

The scenario mirrors a link-switch investigation.  A persistent flow is
archived at four observation points forming a diamond topology, so two
ingress-to-egress routes are possible.  The script then:

1. verifies while one branch lacks evidence (single candidate);
2. submits ("补交") the missing observation and re-verifies (two candidates);
3. backfills a backup-only observation point;
4. delivers a contradicting record that turns one hop into a conflict, and
   re-verifies to show that record is excluded from the evidence.

It uses only the Python standard library.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

FLOW = {
    "src_ip": "203.0.113.10",
    "dst_ip": "198.51.100.20",
    "src_port": 50001,
    "dst_port": 443,
    "protocol": 6,
}

# node_id -> (export session, observation domain)
POINTS = {
    "ing": ("pv-session-ing", 101),
    "a": ("pv-session-a", 102),
    "b": ("pv-session-b", 103),
    "eg": ("pv-session-eg", 104),
}

TOPOLOGY = {
    "nodes": [
        {"node_id": node_id, "session_id": session,
         "observation_domain_id": domain}
        for node_id, (session, domain) in POINTS.items()
    ],
    "edges": [
        {"source": "ing", "target": "a"},
        {"source": "ing", "target": "b"},
        {"source": "a", "target": "eg"},
        {"source": "b", "target": "eg"},
    ],
}

WINDOW = {"start_ms": 1_700_000_000_000, "end_ms": 1_700_000_060_000}


def call(method: str, url: str, payload: dict | None = None) -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        body = exc.read().decode()
        raise SystemExit(f"{method} {url} -> {exc.code}: {body}") from exc


def show(title: str, obj: dict) -> None:
    print(f"\n=== {title} ===")
    print(json.dumps(obj, indent=2, ensure_ascii=False))


def flow_record(start_ms: int, end_ms: int, **extra) -> dict:
    return {**FLOW, "window_start_ms": start_ms, "window_end_ms": end_ms, **extra}


def packet(records: list[dict], start_seq: int) -> dict:
    return {
        "window": {"start_seq": start_seq, "expected_records": len(records)},
        "first_seq": start_seq,
        "records": records,
    }


def submit(base_url: str, node_id: str, source: str, records: list[dict],
           start_seq: int) -> dict:
    session, domain = POINTS[node_id]
    url = (
        f"{base_url}/sessions/{session}/domains/{domain}/{source}/submissions"
    )
    return call("POST", url, {"packets": [packet(records, start_seq)]})


def verify(base_url: str) -> dict:
    return call(
        "POST",
        f"{base_url}/path-verifications",
        {
            "flow": FLOW,
            "investigation_window": WINDOW,
            "topology": TOPOLOGY,
            "ingress_node": "ing",
            "egress_node": "eg",
        },
    )


def summarize(result: dict) -> dict:
    return {
        "verification_id": result["verification_id"],
        "commit_seq": result["commit_seq"],
        "status": result["status"],
        "candidate_count": result["candidate_count"],
        "results_truncated": result["results_truncated"],
        "nodes_without_evidence": result["nodes_without_evidence"],
        "paths": [
            {
                "observation_points": path["observation_points"],
                "overlap": (
                    None
                    if path["overlap_start_ms"] is None
                    else [
                        path["overlap_start_ms"], path["overlap_end_ms"]
                    ]
                ),
                "hops": [
                    {
                        "node": hop["node_id"],
                        "window_start_seq": hop["chosen"]["window_start_seq"],
                        "position": hop["chosen"]["position"],
                        "matching_records": hop["matching_records"],
                        "source": hop["chosen"]["source"],
                    }
                    for hop in path["hops"]
                ],
            }
            for path in result["paths"]
        ],
    }


def main() -> None:
    base_url = (
        sys.argv[1].rstrip("/") if len(sys.argv) > 1
        else "http://localhost:8000"
    )
    print(f"service: {base_url}")
    show("health", call("GET", f"{base_url}/health"))

    start = WINDOW["start_ms"]
    # Primary evidence at ing, a, eg; branch b is still dark.
    show("primary @ ing", submit(base_url, "ing", "primary",
                                 [flow_record(start, start + 20_000)], 7000))
    show("primary @ a", submit(base_url, "a", "primary",
                               [flow_record(start + 5_000, start + 30_000)], 8000))
    show("primary @ eg", submit(base_url, "eg", "primary",
                                [flow_record(start + 10_000, start + 45_000)], 9000))

    first = verify(base_url)
    show("verification 1: only ing->a->eg has complete evidence",
         summarize(first))
    assert first["status"] == "single_candidate"

    # Supplementary submission ("补交") lights up branch b.
    show(
        "supplementary primary @ b",
        submit(
            base_url, "b", "primary",
            [flow_record(start + 6_000, start + 28_000)], 8500,
        ),
    )
    second = verify(base_url)
    show("verification 2: both diamond routes are candidates",
         summarize(second))
    assert second["status"] == "multiple_candidates"
    assert second["commit_seq"] > first["commit_seq"]

    # A second, overlapping window at node b gives two matching records on
    # that hop; the response reports the deterministic choice and alternative.
    show(
        "second window @ b",
        submit(
            base_url, "b", "primary",
            [flow_record(start + 29_000, start + 40_000)], 8600,
        ),
    )
    third = verify(base_url)
    show("verification 3: per-hop alternatives", summarize(third))
    path_b = next(
        p for p in third["paths"]
        if p["observation_points"] == ["ing", "b", "eg"]
    )
    hop_b = path_b["hops"][1]
    assert hop_b["matching_records"] == 2
    assert len(hop_b["alternatives"]) == 1
    assert hop_b["chosen"]["window_start_seq"] == 8500

    # The backup channel re-delivers the same record at node b; the NMS
    # backfill scans it but writes nothing because primary is present.
    show(
        "backup re-delivery @ b (identical content)",
        submit(
            base_url, "b", "backup",
            [flow_record(start + 6_000, start + 28_000)], 8500,
        ),
    )
    session_b, domain_b = POINTS["b"]
    show(
        "backfill @ b (primary present, nothing newly archived)",
        call(
            "POST",
            f"{base_url}/sessions/{session_b}/domains/{domain_b}/backfill",
            {},
        ),
    )

    # A contradicting record at node a conflicts BOTH windows there (the
    # contradicting seq 8000 covers window 8000; window 8100 stays clean), so
    # branch a loses its evidence while branch b survives.
    show(
        "conflicting submission @ a",
        submit(
            base_url, "a", "primary",
            [flow_record(start + 5_000, start + 30_000, bytes=999999)], 8000,
        ),
    )
    fourth = verify(base_url)
    show("verification 4: conflict removes branch a, branch b survives",
         summarize(fourth))
    assert fourth["status"] == "single_candidate"
    assert fourth["paths"][0]["observation_points"] == ["ing", "b", "eg"]
    assert fourth["nodes_without_evidence"] == ["a"]

    print("\npath demo finished successfully")


if __name__ == "__main__":
    main()
