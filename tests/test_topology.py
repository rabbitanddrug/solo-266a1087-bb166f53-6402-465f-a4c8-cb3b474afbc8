"""Unit tests for DAG validation, path enumeration and interval overlap."""

from __future__ import annotations

import pytest

from app.topology import (
    TopologyError,
    closed_intersection,
    enumerate_paths,
    validate_topology,
)


def topo(nodes: list[str], edges: list[tuple[str, str]]) -> dict:
    return {
        "nodes": nodes,
        "edges": [{"source": s, "target": t} for s, t in edges],
    }


def test_valid_diamond_enumerates_all_paths() -> None:
    topology = topo(
        ["ing", "a", "b", "eg"],
        [("ing", "a"), ("ing", "b"), ("a", "eg"), ("b", "eg")],
    )
    validate_topology(topology)
    paths, truncated = enumerate_paths(topology, "ing", "eg", 100)
    assert paths == [["ing", "a", "eg"], ["ing", "b", "eg"]]
    assert truncated is False


def test_linear_topology_single_path() -> None:
    topology = topo(["n0", "n1", "n2"], [("n0", "n1"), ("n1", "n2")])
    validate_topology(topology)
    paths, truncated = enumerate_paths(topology, "n0", "n2", 10)
    assert paths == [["n0", "n1", "n2"]]
    assert truncated is False


def test_ingress_equals_egress_yields_zero_hop_path() -> None:
    topology = topo(["x", "y"], [("x", "y")])
    validate_topology(topology)
    paths, truncated = enumerate_paths(topology, "x", "x", 10)
    assert paths == [["x"]]
    assert truncated is False


def test_no_route_to_egress_returns_no_paths() -> None:
    topology = topo(["a", "b"], [("b", "a")])
    validate_topology(topology)
    paths, _ = enumerate_paths(topology, "a", "b", 10)
    assert paths == []


def test_enumeration_is_bounded_and_signals_truncation() -> None:
    # Ladder: 2^k parallel paths from s to t.
    nodes = ["s", "t"]
    edges: list[tuple[str, str]] = []
    layers = 5
    for layer in range(layers):
        nodes.append(f"u{layer}")
        nodes.append(f"v{layer}")
    edges.append(("s", "u0"))
    edges.append(("s", "v0"))
    for layer in range(layers - 1):
        for cur in ("u", "v"):
            for nxt in ("u", "v"):
                edges.append((f"{cur}{layer}", f"{nxt}{layer + 1}"))
    edges.append((f"u{layers - 1}", "t"))
    edges.append((f"v{layers - 1}", "t"))
    topology = topo(nodes, edges)
    validate_topology(topology)
    paths, truncated = enumerate_paths(topology, "s", "t", 4)
    assert len(paths) == 4
    assert truncated is True


def test_duplicate_node_rejected() -> None:
    with pytest.raises(TopologyError):
        validate_topology(topo(["a", "a"], []))


def test_edge_to_unknown_node_rejected() -> None:
    with pytest.raises(TopologyError):
        validate_topology(topo(["a"], [("a", "ghost")]))


def test_self_loop_rejected() -> None:
    with pytest.raises(TopologyError):
        validate_topology(topo(["a"], [("a", "a")]))


def test_directed_cycle_rejected() -> None:
    with pytest.raises(TopologyError):
        validate_topology(
            topo(["a", "b", "c"], [("a", "b"), ("b", "c"), ("c", "a")])
        )


def test_duplicate_edge_rejected() -> None:
    with pytest.raises(TopologyError):
        validate_topology(topo(["a", "b"], [("a", "b"), ("a", "b")]))


def test_enumerate_unknown_endpoint_rejected() -> None:
    topology = topo(["a"], [])
    validate_topology(topology)
    with pytest.raises(TopologyError):
        enumerate_paths(topology, "a", "ghost", 10)


def test_closed_intersection() -> None:
    assert closed_intersection(0, 10, 5, 15) == (5, 10)
    # Touching endpoints share one instant because both intervals are closed.
    assert closed_intersection(0, 10, 10, 20) == (10, 10)
    assert closed_intersection(0, 9, 10, 20) is None
