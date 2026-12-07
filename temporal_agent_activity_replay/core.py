"""Core deterministic replay verifier for durable agent workflow histories."""
import hashlib
import json
from dataclasses import dataclass, field
from difflib import SequenceMatcher
from enum import Enum
from typing import Any, Dict, List, Optional, Sequence, Tuple


class EventType(str, Enum):
    WORKFLOW_STARTED = "WORKFLOW_STARTED"
    ACTIVITY_SCHEDULED = "ACTIVITY_SCHEDULED"
    ACTIVITY_COMPLETED = "ACTIVITY_COMPLETED"
    ACTIVITY_FAILED = "ACTIVITY_FAILED"
    TIMER_STARTED = "TIMER_STARTED"
    TIMER_FIRED = "TIMER_FIRED"
    SIGNAL_RECEIVED = "SIGNAL_RECEIVED"
    SIDE_EFFECT_MARKER = "SIDE_EFFECT_MARKER"
    CLOCK_READ = "CLOCK_READ"
    RNG_DRAW = "RNG_DRAW"
    WORKFLOW_COMPLETED = "WORKFLOW_COMPLETED"


class MismatchKind(str, Enum):
    TOOL_ORDER_DIVERGENCE = "TOOL_ORDER_DIVERGENCE"
    TOOL_NAME_MISMATCH = "TOOL_NAME_MISMATCH"
    EVENT_TYPE_MISMATCH = "EVENT_TYPE_MISMATCH"
    PAYLOAD_DRIFT = "PAYLOAD_DRIFT"
    NONDETERMINISTIC_CLOCK = "NONDETERMINISTIC_CLOCK"
    NONDETERMINISTIC_RNG = "NONDETERMINISTIC_RNG"
    SIDE_EFFECT_UNRECORDED = "SIDE_EFFECT_UNRECORDED"
    TIMER_MISMATCH = "TIMER_MISMATCH"
    MISSING_EVENT = "MISSING_EVENT"
    UNEXPECTED_EVENT = "UNEXPECTED_EVENT"


class NonDeterminismError(RuntimeError):
    """Raised when strict replay verification detects non-deterministic divergence."""


def canonical_payload_digest(payload: Any) -> str:
    """Compute a stable SHA-256 hex digest over arbitrary JSON-serializable payloads."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:16]


@dataclass(frozen=True)
class HistoryEvent:
    event_id: int
    event_type: EventType
    name: str
    payload: Dict[str, Any] = field(default_factory=dict)
    timestamp_ms: int = 0
    attempt: int = 1
    deterministic_source: Optional[str] = None
    idempotency_key: Optional[str] = None

    @classmethod
    def from_dict(cls, raw: Dict[str, Any]) -> "HistoryEvent":
        return cls(
            event_id=int(raw.get("event_id", 0)),
            event_type=EventType(raw["event_type"]),
            name=str(raw.get("name", "")),
            payload=dict(raw.get("payload", {})),
            timestamp_ms=int(raw.get("timestamp_ms", 0)),
            attempt=int(raw.get("attempt", 1)),
            deterministic_source=raw.get("deterministic_source"),
            idempotency_key=raw.get("idempotency_key"),
        )

    def command_signature(self) -> Tuple[str, str]:
        return (self.event_type.value, self.name)


@dataclass(frozen=True)
class ReplayMismatch:
    index: int
    kind: MismatchKind
    recorded_event_id: Optional[int]
    candidate_event_id: Optional[int]
    message: str
    recorded_digest: Optional[str] = None
    candidate_digest: Optional[str] = None


@dataclass
class ReplayVerificationReport:
    deterministic: bool
    recorded_count: int
    candidate_count: int
    matched_events: int
    first_divergence_index: Optional[int]
    recorded_stream_hash: str
    candidate_stream_hash: str
    mismatches: List[ReplayMismatch] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "deterministic": self.deterministic,
            "recordedCount": self.recorded_count,
            "candidateCount": self.candidate_count,
            "matchedEvents": self.matched_events,
            "firstDivergenceIndex": self.first_divergence_index,
            "recordedStreamHash": self.recorded_stream_hash,
            "candidateStreamHash": self.candidate_stream_hash,
            "mismatches": [
                {
                    "index": m.index,
                    "kind": m.kind.value,
                    "recordedEventId": m.recorded_event_id,
                    "candidateEventId": m.candidate_event_id,
                    "message": m.message,
                    "recordedDigest": m.recorded_digest,
                    "candidateDigest": m.candidate_digest,
                }
                for m in self.mismatches
            ],
            "warnings": self.warnings,
        }


_SAFE_CLOCK_SOURCES = frozenset({"workflow.now", "workflow.time_ns", "replay_clock"})
_SAFE_RNG_SOURCES = frozenset({"workflow.random", "workflow.uuid4", "seeded_rng"})


class ReplayVerifier:
    """Compares recorded workflow histories against candidate replay sequences."""

    def __init__(
        self,
        strict_payloads: bool = True,
        ignore_event_types: Optional[Sequence[EventType]] = None,
    ) -> None:
        self.strict_payloads = strict_payloads
        self.ignore_event_types = set(ignore_event_types or ())

    def _stream_hash(self, events: Sequence[HistoryEvent]) -> str:
        items = [
            {
                "type": e.event_type.value,
                "name": e.name,
                "payload": e.payload if self.strict_payloads else {},
            }
            for e in events
        ]
        return canonical_payload_digest(items)

    def _audit_nondeterminism_markers(
        self, candidate: Sequence[HistoryEvent]
    ) -> List[ReplayMismatch]:
        issues: List[ReplayMismatch] = []
        for idx, ev in enumerate(candidate):
            if ev.event_type == EventType.CLOCK_READ:
                src = (ev.deterministic_source or "").lower()
                if src not in _SAFE_CLOCK_SOURCES:
                    issues.append(ReplayMismatch(
                        index=idx,
                        kind=MismatchKind.NONDETERMINISTIC_CLOCK,
                        recorded_event_id=None,
                        candidate_event_id=ev.event_id,
                        message=(
                            f"Raw wall-clock read {ev.name!r} (source={ev.deterministic_source!r}) "
                            "breaks deterministic replay; use workflow.now()"
                        ),
                    ))
            elif ev.event_type == EventType.RNG_DRAW:
                src = (ev.deterministic_source or "").lower()
                if src not in _SAFE_RNG_SOURCES:
                    issues.append(ReplayMismatch(
                        index=idx,
                        kind=MismatchKind.NONDETERMINISTIC_RNG,
                        recorded_event_id=None,
                        candidate_event_id=ev.event_id,
                        message=(
                            f"Unseeded RNG/UUID draw {ev.name!r} (source={ev.deterministic_source!r}) "
                            "breaks replay; use workflow.random() or SideEffect"
                        ),
                    ))
            elif ev.event_type == EventType.SIDE_EFFECT_MARKER and not ev.idempotency_key:
                issues.append(ReplayMismatch(
                    index=idx,
                    kind=MismatchKind.SIDE_EFFECT_UNRECORDED,
                    recorded_event_id=None,
                    candidate_event_id=ev.event_id,
                    message=f"SideEffect {ev.name!r} missing idempotency_key for replay memoization",
                ))
        return issues

    def _compare_pair(
        self, idx: int, rec: HistoryEvent, cand: HistoryEvent, warnings: List[str]
    ) -> Optional[ReplayMismatch]:
        if rec.event_type != cand.event_type:
            return ReplayMismatch(
                index=idx,
                kind=MismatchKind.EVENT_TYPE_MISMATCH,
                recorded_event_id=rec.event_id,
                candidate_event_id=cand.event_id,
                message=f"Expected {rec.event_type.value}({rec.name}), got {cand.event_type.value}({cand.name})",
            )

        if rec.name != cand.name:
            kind = (
                MismatchKind.TIMER_MISMATCH
                if rec.event_type in (EventType.TIMER_STARTED, EventType.TIMER_FIRED)
                else MismatchKind.TOOL_NAME_MISMATCH
            )
            return ReplayMismatch(
                index=idx,
                kind=kind,
                recorded_event_id=rec.event_id,
                candidate_event_id=cand.event_id,
                message=f"Activity/event name diverged: recorded={rec.name!r}, candidate={cand.name!r}",
            )

        if rec.event_type == EventType.CLOCK_READ and rec.timestamp_ms != cand.timestamp_ms:
            if (cand.deterministic_source or "").lower() not in _SAFE_CLOCK_SOURCES:
                return ReplayMismatch(
                    index=idx,
                    kind=MismatchKind.NONDETERMINISTIC_CLOCK,
                    recorded_event_id=rec.event_id,
                    candidate_event_id=cand.event_id,
                    message=f"Clock timestamp drifted from {rec.timestamp_ms}ms to {cand.timestamp_ms}ms",
                )

        if self.strict_payloads:
            rec_dig = canonical_payload_digest(rec.payload)
            cand_dig = canonical_payload_digest(cand.payload)
            if rec_dig != cand_dig:
                kind = (
                    MismatchKind.NONDETERMINISTIC_RNG
                    if rec.event_type == EventType.RNG_DRAW
                    else (
                        MismatchKind.TIMER_MISMATCH
                        if rec.event_type in (EventType.TIMER_STARTED, EventType.TIMER_FIRED)
                        else MismatchKind.PAYLOAD_DRIFT
                    )
                )
                return ReplayMismatch(
                    index=idx,
                    kind=kind,
                    recorded_event_id=rec.event_id,
                    candidate_event_id=cand.event_id,
                    message=f"Payload digest drift on {rec.event_type.value}({rec.name})",
                    recorded_digest=rec_dig,
                    candidate_digest=cand_dig,
                )

        if rec.attempt != cand.attempt:
            warnings.append(
                f"Attempt count differed on {rec.name!r} at index {idx}: recorded={rec.attempt}, candidate={cand.attempt}"
            )
        return None

    def verify(
        self,
        recorded: Sequence[HistoryEvent],
        candidate: Sequence[HistoryEvent],
        strict: bool = False,
    ) -> ReplayVerificationReport:
        """Verify candidate replay event stream against recorded workflow history."""
        rec_filtered = [e for e in recorded if e.event_type not in self.ignore_event_types]
        cand_filtered = [e for e in candidate if e.event_type not in self.ignore_event_types]

        warnings: List[str] = []
        mismatches: List[ReplayMismatch] = []
        mismatches.extend(self._audit_nondeterminism_markers(cand_filtered))

        rec_sigs = [e.command_signature() for e in rec_filtered]
        cand_sigs = [e.command_signature() for e in cand_filtered]

        matcher = SequenceMatcher(a=rec_sigs, b=cand_sigs, autojunk=False)
        matched_count = 0
        pending_missing: List[Tuple[int, HistoryEvent]] = []
        pending_unexpected: List[Tuple[int, HistoryEvent]] = []

        for tag, i1, i2, j1, j2 in matcher.get_opcodes():
            if tag == "equal":
                for offset in range(i2 - i1):
                    r_ev = rec_filtered[i1 + offset]
                    c_ev = cand_filtered[j1 + offset]
                    mm = self._compare_pair(i1 + offset, r_ev, c_ev, warnings)
                    if mm is not None:
                        mismatches.append(mm)
                    else:
                        matched_count += 1
            elif tag == "replace":
                rec_slice = rec_filtered[i1:i2]
                cand_slice = cand_filtered[j1:j2]
                if sorted(e.command_signature() for e in rec_slice) == sorted(
                    e.command_signature() for e in cand_slice
                ):
                    mismatches.append(ReplayMismatch(
                        index=i1,
                        kind=MismatchKind.TOOL_ORDER_DIVERGENCE,
                        recorded_event_id=rec_slice[0].event_id,
                        candidate_event_id=cand_slice[0].event_id,
                        message=(
                            f"Tool/event call order diverged at index {i1}: "
                            f"recorded={[e.name for e in rec_slice]}, "
                            f"candidate={[e.name for e in cand_slice]}"
                        ),
                    ))
                else:
                    pair_len = min(len(rec_slice), len(cand_slice))
                    for k in range(pair_len):
                        mm = self._compare_pair(i1 + k, rec_slice[k], cand_slice[k], warnings)
                        if mm is not None:
                            mismatches.append(mm)
                    for k in range(pair_len, len(rec_slice)):
                        pending_missing.append((i1 + k, rec_slice[k]))
                    for k in range(pair_len, len(cand_slice)):
                        pending_unexpected.append((j1 + k, cand_slice[k]))
            elif tag == "delete":
                for k in range(i1, i2):
                    pending_missing.append((k, rec_filtered[k]))
            elif tag == "insert":
                for k in range(j1, j2):
                    pending_unexpected.append((k, cand_filtered[k]))

        # Pair moved/swapped events sharing identical (event_type, name) as TOOL_ORDER_DIVERGENCE
        used_unexpected: set = set()
        for r_idx, r_ev in pending_missing:
            sig = r_ev.command_signature()
            matched_pos = None
            for pos, (c_idx, c_ev) in enumerate(pending_unexpected):
                if pos not in used_unexpected and c_ev.command_signature() == sig:
                    matched_pos = pos
                    break
            if matched_pos is not None:
                used_unexpected.add(matched_pos)
                c_idx, c_ev = pending_unexpected[matched_pos]
                mismatches.append(ReplayMismatch(
                    index=min(r_idx, c_idx),
                    kind=MismatchKind.TOOL_ORDER_DIVERGENCE,
                    recorded_event_id=r_ev.event_id,
                    candidate_event_id=c_ev.event_id,
                    message=(
                        f"Tool/event {r_ev.event_type.value}({r_ev.name}) reordered: "
                        f"recorded at index {r_idx}, candidate at index {c_idx}"
                    ),
                ))
            else:
                mismatches.append(ReplayMismatch(
                    index=r_idx,
                    kind=MismatchKind.MISSING_EVENT,
                    recorded_event_id=r_ev.event_id,
                    candidate_event_id=None,
                    message=f"Recorded event {r_ev.event_type.value}({r_ev.name}) omitted in candidate replay",
                ))

        for pos, (c_idx, c_ev) in enumerate(pending_unexpected):
            if pos not in used_unexpected:
                mismatches.append(ReplayMismatch(
                    index=c_idx,
                    kind=MismatchKind.UNEXPECTED_EVENT,
                    recorded_event_id=None,
                    candidate_event_id=c_ev.event_id,
                    message=f"Extra event {c_ev.event_type.value}({c_ev.name}) emitted during candidate replay",
                ))

        mismatches.sort(key=lambda m: (m.index, m.kind.value))
        first_div = mismatches[0].index if mismatches else None
        deterministic = len(mismatches) == 0

        report = ReplayVerificationReport(
            deterministic=deterministic,
            recorded_count=len(rec_filtered),
            candidate_count=len(cand_filtered),
            matched_events=matched_count,
            first_divergence_index=first_div,
            recorded_stream_hash=self._stream_hash(rec_filtered),
            candidate_stream_hash=self._stream_hash(cand_filtered),
            mismatches=mismatches,
            warnings=warnings,
        )
        if strict and not deterministic:
            raise NonDeterminismError(mismatches[0].message)
        return report
