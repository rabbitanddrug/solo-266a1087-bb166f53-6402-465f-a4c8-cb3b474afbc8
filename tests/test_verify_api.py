"""HTTP-level tests for the path-verification endpoint."""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.main import create_app

FLOW = {
    "src_ip": "10.0.0.1",
    "dst_ip": "10.0.0.2",
    "src_port": 1234,
    "dst_port": 80,
    "protocol": 6,
}

TOPOLOGY = {
    "nodes": [
        {"node_id": "ing", "session_id": "s-ing", "observation_domain_id": 1},
        {"node_id": "mid", "session_id": "s-mid", "observation_domain_id": 2},
        {"node_id": "eg", "session_id": "s-eg", "observation_domain_id": 3},
    ],
    "edges": [
        {"source": "ing", "target": "mid"},
        {"source": "mid", "target": "eg"},
    ],
}


def verification(window=(0, 100), topology=None, ingress="ing", egress="eg"):
    return {
        "flow": FLOW,
        "investigation_window": {
            "start_ms": window[0],
            "end_ms": window[1],
        },
        "topology": topology or TOPOLOGY,
        "ingress_node": ingress,
        "egress_node": egress,
    }


def record(start_ms: int, end_ms: int) -> dict:
    return {**FLOW, "window_start_ms": start_ms, "window_end_ms": end_ms}


def packet(records, start=1000):
    n = len(records)
    return {
        "window": {"start_seq": start, "expected_records": max(n, 1)},
        "first_seq": start,
        "records": records,
    }


def submit(client: TestClient, session: str, domain: int, records) -> None:
    r = client.post(
        f"/sessions/{session}/domains/{domain}/primary/submissions",
        json={"packets": [packet(records)]},
    )
    assert r.status_code == 200, r.text


def test_verify_returns_single_candidate_with_per_hop_refs(tmp_path) -> None:
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        submit(client, "s-ing", 1, [record(10, 40)])
        submit(client, "s-mid", 2, [record(20, 60)])
        submit(client, "s-eg", 3, [record(30, 80)])

        r = client.post("/path-verifications", json=verification())
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["status"] == "single_candidate"
        assert body["candidate_count"] == 1
        assert body["verification_id"]
        assert body["commit_seq"] >= 1
        path = body["paths"][0]
        assert path["observation_points"] == ["ing", "mid", "eg"]
        assert (path["overlap_start_ms"], path["overlap_end_ms"]) == (30, 40)
        hop = path["hops"][0]
        assert hop["chosen"]["window_start_seq"] == 1000
        assert hop["chosen"]["position"] == 0
        assert hop["chosen"]["seq"] == 1000
        assert hop["chosen"]["source"] == "primary"
        assert body["nodes_without_evidence"] == []


def test_verify_no_complete_evidence(tmp_path) -> None:
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        submit(client, "s-ing", 1, [record(10, 40)])
        submit(client, "s-mid", 2, [record(20, 60)])
        # egress silent
        r = client.post("/path-verifications", json=verification())
        assert r.status_code == 200
        body = r.json()
        assert body["status"] == "no_complete_evidence"
        assert body["paths"] == []
        assert body["nodes_without_evidence"] == ["eg"]


def test_verify_caps_at_two_paths(tmp_path) -> None:
    topology = {
        "nodes": [
            {"node_id": "ing", "session_id": "s0", "observation_domain_id": 0},
            {"node_id": "a", "session_id": "s1", "observation_domain_id": 1},
            {"node_id": "b", "session_id": "s2", "observation_domain_id": 2},
            {"node_id": "c", "session_id": "s3", "observation_domain_id": 3},
            {"node_id": "eg", "session_id": "s4", "observation_domain_id": 4},
        ],
        "edges": [
            {"source": "ing", "target": "a"},
            {"source": "ing", "target": "b"},
            {"source": "ing", "target": "c"},
            {"source": "a", "target": "eg"},
            {"source": "b", "target": "eg"},
            {"source": "c", "target": "eg"},
        ],
    }
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        for node in topology["nodes"]:
            submit(
                client,
                node["session_id"],
                node["observation_domain_id"],
                [record(10, 90)],
            )
        r = client.post(
            "/path-verifications", json=verification(topology=topology)
        )
        assert r.status_code == 200
        body = r.json()
        assert body["candidate_count"] == 3
        assert len(body["paths"]) == 2
        assert body["results_truncated"] is True


def test_verify_reverification_picks_up_backfilled_evidence(tmp_path) -> None:
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        submit(client, "s-ing", 1, [record(10, 40)])
        submit(client, "s-eg", 3, [record(30, 80)])
        # mid holds backup evidence only.
        stored = client.post(
            "/sessions/s-mid/domains/2/backup/submissions",
            json={"packets": [packet([record(20, 60)])]},
        )
        assert stored.status_code == 200

        first = client.post("/path-verifications", json=verification()).json()
        assert first["status"] == "no_complete_evidence"

        bf = client.post("/sessions/s-mid/domains/2/backfill", json={})
        assert bf.status_code == 200

        second = client.post("/path-verifications", json=verification()).json()
        assert second["commit_seq"] > first["commit_seq"]
        assert second["status"] == "single_candidate"
        assert second["paths"][0]["hops"][1]["chosen"]["source"] == "backfill"


def test_verify_excludes_later_conflict(tmp_path) -> None:
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        submit(client, "s-ing", 1, [record(10, 40)])
        submit(client, "s-mid", 2, [record(20, 60)])
        submit(client, "s-eg", 3, [record(30, 80)])
        # A contradictory observation conflicts mid's archived position.
        conflict = client.post(
            "/sessions/s-mid/domains/2/primary/submissions",
            json={"packets": [packet([{**record(20, 60), "bytes": 7}])]},
        )
        assert conflict.status_code == 200
        body = client.post("/path-verifications", json=verification()).json()
        assert body["status"] == "no_complete_evidence"
        assert body["nodes_without_evidence"] == ["mid"]


def test_verify_invalid_topology_returns_422(tmp_path) -> None:
    bad = {
        "nodes": TOPOLOGY["nodes"],
        "edges": [{"source": "ing", "target": "ghost"}],
    }
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        r = client.post(
            "/path-verifications", json=verification(topology=bad)
        )
        assert r.status_code == 422
        assert r.json()["detail"]["error"] == "invalid_topology"


def test_verify_unknown_ingress_returns_422(tmp_path) -> None:
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        r = client.post(
            "/path-verifications", json=verification(ingress="ghost")
        )
        assert r.status_code == 422
        assert r.json()["detail"]["error"] == "invalid_topology"


def test_verify_rejects_reversed_time_window(tmp_path) -> None:
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        r = client.post(
            "/path-verifications", json=verification(window=(100, 0))
        )
        assert r.status_code == 422


def test_verify_rejects_bad_five_tuple(tmp_path) -> None:
    with TestClient(create_app(str(tmp_path / "api.db"))) as client:
        payload = verification()
        payload["flow"]["src_port"] = 70000
        r = client.post("/path-verifications", json=payload)
        assert r.status_code == 422
