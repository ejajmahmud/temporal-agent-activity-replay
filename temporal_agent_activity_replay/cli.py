"""CLI for Temporal Agent Activity Replay."""
import argparse
import json
from typing import List, Optional
from .core import EventType, HistoryEvent, ReplayVerifier


def _demo_streams():
    recorded = [
        HistoryEvent(1, EventType.WORKFLOW_STARTED, "agent_triage", {"ticket": "ENG-101"}),
        HistoryEvent(2, EventType.ACTIVITY_SCHEDULED, "fetch_logs", {"service": "auth"}),
        HistoryEvent(3, EventType.ACTIVITY_COMPLETED, "fetch_logs", {"lines": 420}),
        HistoryEvent(4, EventType.WORKFLOW_COMPLETED, "agent_triage", {"status": "ok"}),
    ]
    candidate = list(recorded)
    return recorded, candidate


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Verify deterministic replay of durable agent histories")
    parser.add_argument("--recorded", help="Path to recorded history JSON list")
    parser.add_argument("--candidate", help="Path to candidate replay JSON list")
    parser.add_argument("--ignore-payloads", action="store_true", help="Skip payload digest comparison")
    args = parser.parse_args(argv)

    if args.recorded and args.candidate:
        with open(args.recorded, "r", encoding="utf-8") as fh:
            recorded = [HistoryEvent.from_dict(x) for x in json.load(fh)]
        with open(args.candidate, "r", encoding="utf-8") as fh:
            candidate = [HistoryEvent.from_dict(x) for x in json.load(fh)]
    else:
        recorded, candidate = _demo_streams()

    report = ReplayVerifier(strict_payloads=not args.ignore_payloads).verify(recorded, candidate)
    print(json.dumps(report.to_dict(), indent=2))
    return 0 if report.deterministic else 1


if __name__ == "__main__":
    raise SystemExit(main())
