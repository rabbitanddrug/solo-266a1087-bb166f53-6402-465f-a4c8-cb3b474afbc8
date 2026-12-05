"""Pydantic request and response models for the reconciliation API."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from .window import MAX_EXPECTED

SEQ_MIN = 0
SEQ_MAX = (1 << 32) - 1

# Fixed field names used inside decoded flow records when path
# verification needs the five-tuple and the aligned UTC-ms window.
TUPLE_FIELDS = (
    "src_ip",
    "dst_ip",
    "src_port",
    "dst_port",
    "protocol",
)
WINDOW_START_FIELD = "window_start_ms"
WINDOW_END_FIELD = "window_end_ms"


class WindowSpec(BaseModel):
    """An audit window: start sequence number and expected record count."""

    start_seq: int = Field(
        ge=SEQ_MIN,
        le=SEQ_MAX,
        description="32-bit sequence number of the first record position",
    )
    expected_records: int = Field(
        gt=0,
        lt=MAX_EXPECTED,
        description="Number of record positions in the window; 0 < n < 2**31",
    )


class PacketIn(BaseModel):
    """One already-decoded IPFIX packet.

    ``first_seq`` is the 32-bit sequence number of the first record in the
    packet.  ``records`` are the decoded flow records in packet order.
    """

    window: WindowSpec
    first_seq: int = Field(ge=SEQ_MIN, le=SEQ_MAX)
    records: list[dict[str, Any]] = Field(
        min_length=1,
        description="Decoded records, ordered as they appear in the packet",
    )

    @field_validator("records")
    @classmethod
    def _records_must_be_objects(cls, value: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if any(not isinstance(item, dict) for item in value):
            raise ValueError("each decoded record must be a JSON object")
        return value


class SubmitRequest(BaseModel):
    packets: list[PacketIn] = Field(min_length=1)


class SubmitReport(BaseModel):
    """Result of a supplementary submission (补交)."""

    packets_scanned: int = Field(
        description="Packets actually scanned while reconciling this submission",
    )
    records_scanned: int
    records_archived: int = 0
    records_stored: int = 0
    records_duplicate: int = 0
    conflicts_detected: int = 0


class BackfillRequest(BaseModel):
    """NMS-initiated backfill from the backup channel (补录).

    When ``window_start_seq`` is given, only backup packets for that window
    are scanned; otherwise every stored backup packet in the domain is.
    """

    window_start_seq: int | None = Field(default=None, ge=SEQ_MIN, le=SEQ_MAX)


class BackfillReport(BaseModel):
    """Result of a backfill (补录)."""

    packets_scanned: int = Field(
        description="Backup packets actually scanned while reconciling",
    )
    records_scanned: int
    records_archived: int = 0
    records_already_archived: int = 0
    records_skipped_primary_present: int = 0
    records_skipped_inconsistent: int = 0
    conflicts_detected: int = 0


class WindowOut(BaseModel):
    start_seq: int
    expected_records: int
    end_seq_exclusive: int = Field(
        description="Sequence number one past the last position (after 32-bit wrap)"
    )


class ArchivedRecordOut(BaseModel):
    window_start_seq: int
    position: int
    seq: int
    content: Any
    source: Literal["primary", "backfill"]


class ConflictContentOut(BaseModel):
    content: Any
    sources: list[str]


class ConflictOut(BaseModel):
    window_start_seq: int
    position: int
    seq: int
    archived_content: Any | None = None
    archived_source: Literal["primary", "backfill"] | None = None
    contents: list[ConflictContentOut]


class GapIntervalOut(BaseModel):
    """Half-open interval of positions with neither a clean archived record
    nor a conflict."""

    window_start_seq: int
    start_position: int
    end_position_exclusive: int
    start_seq: int
    end_seq_exclusive: int
    position_count: int


class SummaryOut(BaseModel):
    expected_records: int
    archived_records: int
    conflict_records: int
    gap_records: int
    pending_backfill_records: int = Field(
        description="Unarchived gap positions that a consistent backup can fill"
    )


class QueryResponse(BaseModel):
    session_id: str
    observation_domain_id: int
    windows: list[WindowOut]
    archived_records: list[ArchivedRecordOut]
    conflicts: list[ConflictOut]
    gaps: list[GapIntervalOut]
    summary: SummaryOut


class HealthResponse(BaseModel):
    status: Literal["ok"]


# --------------------------------------------------------------------- path verification


class FiveTuple(BaseModel):
    """The flow five-tuple; every component must match the archived record."""

    src_ip: str = Field(min_length=1)
    dst_ip: str = Field(min_length=1)
    src_port: int = Field(ge=0, le=65535)
    dst_port: int = Field(ge=0, le=65535)
    protocol: int = Field(ge=0, le=255)


class TimeWindowMs(BaseModel):
    """Closed investigation interval in aligned UTC milliseconds."""

    start_ms: int = Field(ge=0, description="Inclusive UTC-ms window start")
    end_ms: int = Field(ge=0, description="Inclusive UTC-ms window end")

    @model_validator(mode="after")
    def _closed_window_must_be_ordered(self) -> "TimeWindowMs":
        if self.end_ms < self.start_ms:
            raise ValueError("end_ms must be >= start_ms")
        return self


class ObservationPoint(BaseModel):
    """One topology node: an export session plus an observation domain."""

    node_id: str = Field(min_length=1)
    session_id: str = Field(min_length=1)
    observation_domain_id: int


class TopologyEdge(BaseModel):
    source: str = Field(min_length=1)
    target: str = Field(min_length=1)


class TopologySpec(BaseModel):
    nodes: list[ObservationPoint] = Field(min_length=1)
    edges: list[TopologyEdge] = Field(default_factory=list)


class PathVerificationRequest(BaseModel):
    flow: FiveTuple
    investigation_window: TimeWindowMs
    topology: TopologySpec
    ingress_node: str = Field(min_length=1)
    egress_node: str = Field(min_length=1)


class EvidenceRef(BaseModel):
    """Pointer to one archived record used as path evidence."""

    session_id: str
    observation_domain_id: int
    window_start_seq: int
    position: int
    seq: int
    record: dict[str, Any]
    window_start_ms: int
    window_end_ms: int
    source: Literal["primary", "backfill"]


class HopEvidence(BaseModel):
    node_id: str
    session_id: str
    observation_domain_id: int
    matching_records: int = Field(
        description="Clean archived records at this hop matching tuple and window"
    )
    chosen: EvidenceRef = Field(
        description="Deterministically chosen evidence for this hop"
    )
    alternatives: list[EvidenceRef] = Field(
        default_factory=list,
        description="Other equally valid archived records at this hop, same order",
    )


class CandidatePathOut(BaseModel):
    observation_points: list[str]
    hops: list[HopEvidence]
    overlap_start_ms: int | None = Field(
        default=None,
        description=(
            "Start of the instant shared by every hop window and the "
            "investigation window; null when the hops have no common instant "
            "even though each intersects the investigation window"
        ),
    )
    overlap_end_ms: int | None = None


class PathVerificationResponse(BaseModel):
    verification_id: str
    commit_seq: int = Field(
        description="Monotonic committed-state marker this verification read"
    )
    flow: FiveTuple
    investigation_window: TimeWindowMs
    ingress_node: str
    egress_node: str
    status: Literal["no_complete_evidence", "single_candidate", "multiple_candidates"]
    candidate_count: int
    results_truncated: bool = Field(
        description="True when more than two candidate paths exist"
    )
    paths: list[CandidatePathOut] = Field(max_length=2)
    nodes_without_evidence: list[str]
    topology_path_count: int = Field(
        description="Distinct ingress-to-egress node sequences in the DAG"
    )
    topology_paths_truncated: bool
