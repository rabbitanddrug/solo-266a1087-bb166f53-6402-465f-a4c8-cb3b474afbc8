"""Directed-acyclic-topology helpers for path verification.

The topology is given as a set of node ids (each node is one observation
point, i.e. one ``(export session, observation domain)`` pair) plus directed
edges.  Path verification only considers directed paths from the ingress
node to the egress node that follow declared edges, so the graph is
validated up front: unknown edge endpoints, self loops and directed cycles
are rejected before any archived evidence is read.
"""

from __future__ import annotations

from typing import Any


class TopologyError(ValueError):
    """The submitted topology is malformed or not a DAG."""


def validate_topology(topology: dict[str, Any]) -> None:
    """Validate ``nodes``/``edges`` and the DAG property.

    Raises :class:`TopologyError` (a ``ValueError``) on the first problem so
    the HTTP layer can map it to ``422``.
    """
    nodes = topology.get("nodes")
    edges = topology.get("edges", [])
    if not isinstance(nodes, list) or not nodes:
        raise TopologyError("topology.nodes must be a non-empty list")
    if any(not isinstance(node, str) or not node for node in nodes):
        raise TopologyError("every node id must be a non-empty string")

    node_set = set(nodes)
    if len(node_set) != len(nodes):
        raise TopologyError("topology.nodes contains duplicates")
    if not isinstance(edges, list):
        raise TopologyError("topology.edges must be a list")

    adjacency: dict[str, list[str]] = {node: [] for node in node_set}
    seen_edges: set[tuple[str, str]] = set()
    for edge in edges:
        if not isinstance(edge, dict):
            raise TopologyError("every edge must be an object")
        source = edge.get("source")
        target = edge.get("target")
        if not isinstance(source, str) or not isinstance(target, str):
            raise TopologyError("every edge needs string 'source' and 'target'")
        if source not in node_set or target not in node_set:
            raise TopologyError(
                f"edge {source!r} -> {target!r} references an unknown node"
            )
        if source == target:
            raise TopologyError(f"self loop on node {source!r} is not allowed")
        pair = (source, target)
        if pair in seen_edges:
            raise TopologyError(f"duplicate edge {source!r} -> {target!r}")
        seen_edges.add(pair)
        adjacency[source].append(target)

    # Deterministic traversal order.
    for targets in adjacency.values():
        targets.sort()

    # Kahn's algorithm: a node left over means a directed cycle exists.
    indegree = {node: 0 for node in node_set}
    for source, target in seen_edges:
        indegree[target] += 1
    ready = sorted(node for node, degree in indegree.items() if degree == 0)
    processed = 0
    while ready:
        node = ready.pop(0)
        processed += 1
        for target in adjacency[node]:
            indegree[target] -= 1
            if indegree[target] == 0:
                ready.append(target)
                ready.sort()
    if processed != len(node_set):
        raise TopologyError("topology must be acyclic; a directed cycle was found")


def enumerate_paths(
    topology: dict[str, Any],
    ingress: str,
    egress: str,
    limit: int,
) -> tuple[list[list[str]], bool]:
    """Enumerate distinct directed node sequences from ingress to egress.

    The graph is assumed to have passed :func:`validate_topology`, so a
    depth-first search always terminates.  Enumeration is bounded by
    ``limit``: when more paths exist, the first ``limit`` in deterministic
    (lexicographic adjacency) order are returned together with
    ``truncated=True``.
    """
    if limit <= 0:
        raise ValueError("path limit must be positive")
    node_set = set(topology["nodes"])
    if ingress not in node_set:
        raise TopologyError(f"ingress node {ingress!r} is not in the topology")
    if egress not in node_set:
        raise TopologyError(f"egress node {egress!r} is not in the topology")

    adjacency: dict[str, list[str]] = {node: [] for node in node_set}
    for edge in topology["edges"]:
        adjacency[edge["source"]].append(edge["target"])
    for targets in adjacency.values():
        targets.sort()

    paths: list[list[str]] = []
    truncated = False

    def visit(node: str, trail: list[str]) -> None:
        nonlocal truncated
        if node == egress:
            if len(paths) < limit:
                paths.append(list(trail))
            else:
                truncated = True
            return
        if truncated:
            return
        for target in adjacency[node]:
            visit(target, [*trail, target])
            if truncated:
                return

    visit(ingress, [ingress])
    return paths, truncated


def closed_intersection(
    start_a: int,
    end_a: int,
    start_b: int,
    end_b: int,
) -> tuple[int, int] | None:
    """Intersection of two closed UTC-millisecond intervals, or ``None``."""
    lo = max(start_a, start_b)
    hi = min(end_a, end_b)
    if lo <= hi:
        return lo, hi
    return None
