"""Engine-level tests for the path-verification feature."""

from __future__ import annotations

import threading

import pytest

from app.models import FiveTuple, TimeWindowMs, TopologySpec
from app.store import BACKUP, PRIMARY, Reconciler
from app.topology import TopologyError

FLOW = {
    "src_ip": "10.0.0.1",
    "dst_ip": "10.0.0.2",
    "src_port": 1234,
    "dst_port": 80,
    "protocol": 6,
}
OTHER_FLOW = {**FLOW, "src_port": 4321}

DIAMOND = {
    "nodes": [
        {"node_id": "ing", "session_id": "s-ing", "observation_domain_id": 1},
        {"node_id": "a", "session_id": "s-a", "observation_domain_id": 2},
        {"node_id": "b", "session_id": "s-b", "observation_domain_id": 3},
        {"node_id": "eg", "session_id": "s-eg", "observation_domain_id": 4},
    ],
    "edges": [
        {"source": "ing", "target": "a"},
        {"source": "ing", "target": "b"},
        {"source": "a", "target": "eg"},
        {"source": "b", "target": "eg"},
    ],
}
POINT = {node["node_id"]: node for node in DIAMOND["nodes"]}


def flow_record(start_ms: int, end_ms: int, flow: dict | None = None) -> dict:
    return {**(flow or FLOW), "window_start_ms": start_ms, "window_end_ms": end_ms}


def packet(records: list[dict], start: int = 1000) -> dict:
    n = len(records)
    return {
        "window": {"start_seq": start, "expected_records": max(n, 1)},
        "first_seq": start,
        "records": records,
    }


def submit_primary(rec: Reconciler, node_id: str, records: list[dict],
                   start: int = 1000) -> None:
    point = POINT[node_id]
    rec.submit(
        point["session_id"],
        point["observation_domain_id"],
        [packet(records, start)],
        PRIMARY,
    )


def request(topology: dict | None = None, window: tuple[int, int] = (0, 100),
            ingress: str = "ing", egress: str = "eg") -> dict:
    return {
        "flow": FiveTuple(**FLOW),
        "investigation_window": TimeWindowMs(
            start_ms=window[0], end_ms=window[1]
        ),
        "topology": TopologySpec.model_validate(topology or DIAMOND),
        "ingress_node": ingress,
        "egress_node": egress,
    }


@pytest.fixture()
def engine(tmp_path):
    r = Reconciler(str(tmp_path / "verify.db"))
    r.connect()
    yield r
    r.close()


def test_two_candidate_paths_through_diamond(engine: Reconciler) -> None:
    # Evidence on every node: both routes are viable.
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    submit_primary(engine, "eg", [flow_record(30, 80)])

    result = engine.verify_paths(request())
    assert result["status"] == "multiple_candidates"
    assert result["candidate_count"] == 2
    assert result["results_truncated"] is False
    assert len(result["paths"]) == 2
    assert result["paths"][0]["observation_points"] == ["ing", "a", "eg"]
    assert result["paths"][1]["observation_points"] == ["ing", "b", "eg"]
    assert result["nodes_without_evidence"] == []
    for path in result["paths"]:
        assert path["overlap_start_ms"] >= 0
        assert path["overlap_end_ms"] <= 100
        assert path["overlap_start_ms"] <= path["overlap_end_ms"]
        for hop in path["hops"]:
            assert hop["matching_records"] == 1
            assert hop["chosen"]["window_start_seq"] == 1000
            assert hop["chosen"]["position"] == 0
            assert hop["alternatives"] == []


def test_missing_evidence_on_one_branch_leaves_single_candidate(
    engine: Reconciler,
) -> None:
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    # Node b never observes the flow.
    submit_primary(engine, "eg", [flow_record(30, 80)])

    result = engine.verify_paths(request())
    assert result["status"] == "single_candidate"
    assert result["candidate_count"] == 1
    assert result["paths"][0]["observation_points"] == ["ing", "a", "eg"]
    assert result["nodes_without_evidence"] == ["b"]
    assert result["topology_path_count"] == 2


def test_no_complete_evidence_when_egress_is_silent(
    engine: Reconciler,
) -> None:
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])

    result = engine.verify_paths(request())
    assert result["status"] == "no_complete_evidence"
    assert result["candidate_count"] == 0
    assert result["paths"] == []
    assert result["nodes_without_evidence"] == ["eg"]


def test_touching_endpoint_still_intersects_closed_window(
    engine: Reconciler,
) -> None:
    # Record window [50, 50] touches the investigation window at instant 50.
    submit_primary(engine, "ing", [flow_record(50, 50)])
    submit_primary(engine, "a", [flow_record(50, 50)])
    submit_primary(engine, "b", [flow_record(50, 50)])
    submit_primary(engine, "eg", [flow_record(50, 50)])

    result = engine.verify_paths(request(window=(50, 50)))
    assert result["candidate_count"] == 2
    assert result["paths"][0]["overlap_start_ms"] == 50
    assert result["paths"][0]["overlap_end_ms"] == 50


def test_window_without_intersection_is_not_evidence(
    engine: Reconciler,
) -> None:
    submit_primary(engine, "ing", [flow_record(10, 49)])
    submit_primary(engine, "a", [flow_record(10, 49)])
    submit_primary(engine, "b", [flow_record(10, 49)])
    submit_primary(engine, "eg", [flow_record(10, 49)])

    result = engine.verify_paths(request(window=(50, 100)))
    assert result["status"] == "no_complete_evidence"
    assert sorted(result["nodes_without_evidence"]) == ["a", "b", "eg", "ing"]


def test_five_tuple_mismatch_excludes_record(engine: Reconciler) -> None:
    submit_primary(engine, "ing", [flow_record(10, 40, OTHER_FLOW)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    submit_primary(engine, "eg", [flow_record(30, 80)])

    result = engine.verify_paths(request())
    assert result["candidate_count"] == 0
    assert result["nodes_without_evidence"] == ["ing"]


def test_conflicted_records_are_excluded(engine: Reconciler) -> None:
    # Clean evidence on ing, a, b; node eg archives one content then a
    # contradicting observation turns that position into a conflict.
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    submit_primary(engine, "eg", [flow_record(30, 80)])
    point = POINT["eg"]
    engine.submit(
        point["session_id"],
        point["observation_domain_id"],
        [packet([{**flow_record(30, 80), "bytes": 999}])],
        PRIMARY,
    )

    result = engine.verify_paths(request())
    assert result["status"] == "no_complete_evidence"
    assert result["nodes_without_evidence"] == ["eg"]


def test_backfilled_records_count_as_evidence(engine: Reconciler) -> None:
    # Nodes a and b are backup-only until the NMS backfills them.
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "eg", [flow_record(30, 80)])
    for node_id in ("a", "b"):
        point = POINT[node_id]
        engine.submit(
            point["session_id"],
            point["observation_domain_id"],
            [packet([flow_record(15, 50)])],
            BACKUP,
        )
    before = engine.verify_paths(request())
    assert before["status"] == "no_complete_evidence"

    point = POINT["a"]
    engine.backfill(point["session_id"], point["observation_domain_id"])
    after = engine.verify_paths(request())
    assert after["status"] == "single_candidate"
    chosen = after["paths"][0]["hops"][1]["chosen"]
    assert chosen["source"] == "backfill"


def test_multiple_matching_records_per_hop_are_reported(
    engine: Reconciler,
) -> None:
    # Two windows at node a both carry a matching record.
    submit_primary(engine, "ing", [flow_record(10, 40)])
    point = POINT["a"]
    engine.submit(
        point["session_id"], point["observation_domain_id"],
        [packet([flow_record(12, 45)], start=1000)], PRIMARY,
    )
    engine.submit(
        point["session_id"], point["observation_domain_id"],
        [packet([flow_record(46, 70)], start=2000)], PRIMARY,
    )
    submit_primary(engine, "b", [flow_record(20, 60)])
    submit_primary(engine, "eg", [flow_record(30, 80)])

    result = engine.verify_paths(request())
    path_a = next(
        p for p in result["paths"]
        if p["observation_points"] == ["ing", "a", "eg"]
    )
    hop_a = path_a["hops"][1]
    assert hop_a["matching_records"] == 2
    assert hop_a["chosen"]["window_start_seq"] == 1000
    assert [alt["window_start_seq"] for alt in hop_a["alternatives"]] == [2000]


def test_results_capped_at_two_paths(engine: Reconciler) -> None:
    # DAG with three ingress->egress routes.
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
    points = {node["node_id"]: node for node in topology["nodes"]}
    for node_id in points:
        point = points[node_id]
        engine.submit(
            point["session_id"], point["observation_domain_id"],
            [packet([flow_record(10, 90)])], PRIMARY,
        )

    result = engine.verify_paths(request(topology=topology))
    assert result["candidate_count"] == 3
    assert result["status"] == "multiple_candidates"
    assert result["results_truncated"] is True
    assert len(result["paths"]) == 2
    assert result["topology_path_count"] == 3


def test_commit_seq_advances_and_reverification_uses_new_state(
    engine: Reconciler,
) -> None:
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    first = engine.verify_paths(request())
    assert first["status"] == "no_complete_evidence"
    seq_before = first["commit_seq"]
    assert seq_before >= 1

    # A supplementary submission ("补交") adds the missing egress evidence.
    submit_primary(engine, "eg", [flow_record(30, 80)])
    second = engine.verify_paths(request())
    assert second["commit_seq"] > seq_before
    assert second["status"] == "multiple_candidates"
    assert second["candidate_count"] == 2


def test_verification_reads_one_snapshot_under_concurrent_submissions(
    engine: Reconciler,
) -> None:
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    submit_primary(engine, "eg", [flow_record(30, 80)])

    seen: list[tuple[str, int]] = []

    def verify() -> None:
        result = engine.verify_paths(request())
        seen.append((result["status"], result["candidate_count"]))

    t_verify = threading.Thread(target=verify)
    point = POINT["ing"]

    def late_submission() -> None:
        engine.submit(
            point["session_id"], point["observation_domain_id"],
            [packet([flow_record(90, 95)], start=3000)], PRIMARY,
        )

    t_submit = threading.Thread(target=late_submission)
    t_verify.start()
    t_submit.start()
    t_verify.join()
    t_submit.join()
    # The verification must return one internally consistent answer.
    assert seen == [("multiple_candidates", 2)]


def test_invalid_topology_raises(engine: Reconciler) -> None:
    bad = {
        "nodes": [
            {"node_id": "ing", "session_id": "s", "observation_domain_id": 1},
        ],
        "edges": [{"source": "ing", "target": "ghost"}],
    }
    with pytest.raises(TopologyError):
        engine.verify_paths(request(topology=bad))


def test_unknown_ingress_raises(engine: Reconciler) -> None:
    with pytest.raises(TopologyError):
        engine.verify_paths(request(ingress="ghost"))


def test_session_and_domain_isolation(engine: Reconciler) -> None:
    # Same sequences/windows in another session must not be picked up.
    submit_primary(engine, "ing", [flow_record(10, 40)])
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    engine.submit(
        "foreign-session", 4, [packet([flow_record(30, 80)])], PRIMARY
    )
    result = engine.verify_paths(request())
    assert result["nodes_without_evidence"] == ["eg"]
    assert result["candidate_count"] == 0


def test_path_overlap_is_intersection_of_all_hops(engine: Reconciler) -> None:
    submit_primary(engine, "ing", [flow_record(10, 90)])
    submit_primary(engine, "a", [flow_record(25, 70)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    submit_primary(engine, "eg", [flow_record(30, 80)])

    result = engine.verify_paths(request(window=(0, 100)))
    path_a, path_b = result["paths"]
    # ing[10,90] n a[25,70] n eg[30,80] n window[0,100] = [30,70]
    assert (path_a["overlap_start_ms"], path_a["overlap_end_ms"]) == (30, 70)
    # ing n b[20,60] n eg = [30,60]
    assert (path_b["overlap_start_ms"], path_b["overlap_end_ms"]) == (30, 60)


def test_disjoint_hop_windows_keep_path_but_null_overlap(
    engine: Reconciler,
) -> None:
    # Linear path ing->a->eg (use branch a only): each hop intersects the
    # investigation window but the hop windows themselves never coincide.
    linear = {
        "nodes": [
            {"node_id": "ing", "session_id": "s-ing", "observation_domain_id": 1},
            {"node_id": "a", "session_id": "s-a", "observation_domain_id": 2},
            {"node_id": "eg", "session_id": "s-eg", "observation_domain_id": 4},
        ],
        "edges": [
            {"source": "ing", "target": "a"},
            {"source": "a", "target": "eg"},
        ],
    }
    submit_primary(engine, "ing", [flow_record(0, 20)])
    submit_primary(engine, "a", [flow_record(30, 50)])
    submit_primary(engine, "eg", [flow_record(60, 80)])

    result = engine.verify_paths(request(topology=linear, window=(0, 100)))
    assert result["candidate_count"] == 1
    path = result["paths"][0]
    assert path["overlap_start_ms"] is None
    assert path["overlap_end_ms"] is None


def test_records_missing_window_fields_are_skipped(engine: Reconciler) -> None:
    point = POINT["ing"]
    engine.submit(
        point["session_id"], point["observation_domain_id"],
        [packet([{**FLOW, "note": "no window"}])], PRIMARY,
    )
    submit_primary(engine, "a", [flow_record(15, 50)])
    submit_primary(engine, "b", [flow_record(20, 60)])
    submit_primary(engine, "eg", [flow_record(30, 80)])
    result = engine.verify_paths(request())
    assert result["nodes_without_evidence"] == ["ing"]
