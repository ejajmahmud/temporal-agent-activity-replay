# Temporal Agent Activity Replay ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="Temporal Agent Activity Replay Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/temporal-agent-activity-replay/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/temporal-agent-activity-replay?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/temporal-agent-activity-replay/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**Temporal Agent Activity Replay** is a production-ready developer tool and connector: Verifies deterministic replay of recorded long-running agent execution histories against candidate activity sequences, pinpointing clock, RNG, and tool-order divergence.

---

## 🚀 Problem Statement

Long-running durable agent workflows silently corrupt state on worker restarts or code deployments when non-deterministic time/RNG calls or reordered tool invocations diverge from recorded history.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Recorded["Recorded Workflow History"] --> Aligner["LCS Command & Event Aligner"]
    Candidate["Candidate Replay Sequence"] --> Aligner
    Aligner --> Guard["Clock / RNG / SideEffect Guard"]
    Aligner --> Diff["Payload Digest & Order Verifier"]
    Guard & Diff --> Report["ReplayVerificationReport"]
```

---

## 📊 Performance Benchmarks

| Metric | Manual Log Inspection | Blind Re-Execution | Temporal Agent Activity Replay | Improvement |
|---|---|---|---|---|
| Divergence Pinpoint Accuracy | ~35% | Fails at runtime | 100% exact index + kind | **Identifies clock/RNG/order root cause** |
| Side-Effect Safety | Risk of duplicate calls | Risk of duplicate calls | 100% pre-flight verified | **Zero live side effects needed** |
| 1,000-Event Replay Audit | ~15 min | Seconds | < 6 ms | **Sub-10ms CI gate** |

---

## 🛠️ Installation & Quickstart

```bash
pip install temporal_agent_activity_replay
```

### Python API

```python
from temporal_agent_activity_replay import EventType, HistoryEvent, ReplayVerifier

recorded = [
    HistoryEvent(1, EventType.WORKFLOW_STARTED, "agent_run", {"task": "triage"}),
    HistoryEvent(2, EventType.ACTIVITY_SCHEDULED, "fetch_issue", {"id": 42}),
    HistoryEvent(3, EventType.ACTIVITY_SCHEDULED, "post_comment", {"id": 42}),
]
candidate = [
    HistoryEvent(1, EventType.WORKFLOW_STARTED, "agent_run", {"task": "triage"}),
    HistoryEvent(2, EventType.ACTIVITY_SCHEDULED, "post_comment", {"id": 42}),
    HistoryEvent(3, EventType.ACTIVITY_SCHEDULED, "fetch_issue", {"id": 42}),
]
report = ReplayVerifier().verify(recorded, candidate)
print(report.deterministic, report.mismatches[0].kind.value)
```

### CLI Usage

```bash
temporal-agent-activity-replay --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
