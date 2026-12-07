import contextlib
import io
import json
import os
import tempfile
import unittest
from temporal_agent_activity_replay import (
    EventType,
    HistoryEvent,
    MismatchKind,
    NonDeterminismError,
    ReplayVerifier,
)
from temporal_agent_activity_replay.cli import main


class TestTemporalAgentActivityReplay(unittest.TestCase):
    def test_exact_replay_is_deterministic(self):
        events = [
            HistoryEvent(1, EventType.WORKFLOW_STARTED, "plan", {"goal": "ship"}),
            HistoryEvent(2, EventType.ACTIVITY_SCHEDULED, "search_docs", {"q": "temporal"}),
            HistoryEvent(3, EventType.CLOCK_READ, "now", {"ts": 1000}, deterministic_source="workflow.now"),
            HistoryEvent(4, EventType.WORKFLOW_COMPLETED, "plan", {"ok": True}),
        ]
        rep = ReplayVerifier().verify(events, events)
        self.assertTrue(rep.deterministic)
        self.assertEqual(rep.matched_events, 4)
        self.assertEqual(rep.recorded_stream_hash, rep.candidate_stream_hash)

    def test_detects_tool_call_order_divergence(self):
        rec = [
            HistoryEvent(1, EventType.WORKFLOW_STARTED, "agent", {}),
            HistoryEvent(2, EventType.ACTIVITY_SCHEDULED, "read_file", {"p": "a.py"}),
            HistoryEvent(3, EventType.ACTIVITY_SCHEDULED, "run_tests", {"p": "a.py"}),
        ]
        cand = [
            HistoryEvent(1, EventType.WORKFLOW_STARTED, "agent", {}),
            HistoryEvent(2, EventType.ACTIVITY_SCHEDULED, "run_tests", {"p": "a.py"}),
            HistoryEvent(3, EventType.ACTIVITY_SCHEDULED, "read_file", {"p": "a.py"}),
        ]
        rep = ReplayVerifier().verify(rec, cand)
        self.assertFalse(rep.deterministic)
        self.assertEqual(rep.mismatches[0].kind, MismatchKind.TOOL_ORDER_DIVERGENCE)
        self.assertEqual(rep.first_divergence_index, 1)

    def test_flags_raw_wall_clock_and_unseeded_rng(self):
        rec = [
            HistoryEvent(1, EventType.CLOCK_READ, "time.time", {"v": 1}, deterministic_source="workflow.now"),
            HistoryEvent(2, EventType.RNG_DRAW, "uuid", {"v": "abc"}, deterministic_source="workflow.uuid4"),
        ]
        cand = [
            HistoryEvent(1, EventType.CLOCK_READ, "time.time", {"v": 2}, deterministic_source="time.time"),
            HistoryEvent(2, EventType.RNG_DRAW, "uuid", {"v": "xyz"}, deterministic_source="random.random"),
        ]
        rep = ReplayVerifier().verify(rec, cand)
        kinds = {m.kind for m in rep.mismatches}
        self.assertIn(MismatchKind.NONDETERMINISTIC_CLOCK, kinds)
        self.assertIn(MismatchKind.NONDETERMINISTIC_RNG, kinds)

    def test_detects_payload_drift_and_missing_event(self):
        rec = [
            HistoryEvent(1, EventType.ACTIVITY_SCHEDULED, "edit_file", {"path": "a.py", "line": 10}),
            HistoryEvent(2, EventType.TIMER_STARTED, "backoff", {"ms": 5000}),
        ]
        cand = [
            HistoryEvent(1, EventType.ACTIVITY_SCHEDULED, "edit_file", {"path": "a.py", "line": 99}),
        ]
        rep = ReplayVerifier().verify(rec, cand)
        kinds = {m.kind for m in rep.mismatches}
        self.assertIn(MismatchKind.PAYLOAD_DRIFT, kinds)
        self.assertIn(MismatchKind.MISSING_EVENT, kinds)

    def test_strict_raises_nondeterminism_error(self):
        rec = [HistoryEvent(1, EventType.ACTIVITY_SCHEDULED, "a", {})]
        cand = [HistoryEvent(1, EventType.ACTIVITY_SCHEDULED, "b", {})]
        with self.assertRaises(NonDeterminismError):
            ReplayVerifier().verify(rec, cand, strict=True)

    def test_cli_demo_and_file_divergence(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        self.assertTrue(json.loads(buf.getvalue())["deterministic"])

        with tempfile.TemporaryDirectory() as tmp:
            rec_p = os.path.join(tmp, "rec.json")
            cand_p = os.path.join(tmp, "cand.json")
            with open(rec_p, "w", encoding="utf-8") as fh:
                json.dump([{"event_id": 1, "event_type": "ACTIVITY_SCHEDULED", "name": "a"}], fh)
            with open(cand_p, "w", encoding="utf-8") as fh:
                json.dump([{"event_id": 1, "event_type": "ACTIVITY_SCHEDULED", "name": "b"}], fh)
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = main(["--recorded", rec_p, "--candidate", cand_p])
            self.assertEqual(rc2, 1)


if __name__ == "__main__":
    unittest.main()
