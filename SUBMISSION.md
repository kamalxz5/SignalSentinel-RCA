# SignalSentinel RCA — Level 2 Complete Solution submission

## Submission summary

SignalSentinel RCA is an end-to-end, read-only self-healing **decision-support** workflow. It detects an abnormal live-platform signal, investigates and diagnoses the root cause, then generates a sealed remediation recommendation and stops at a mandatory human approval gate. It never changes an investigated system.

## Level 1 + Level 2 requirement mapping

| Requirement | Evidence in this repository |
|---|---|
| Take an abnormal signal from a live data platform | `LivePlatformTwin` simulates a live 10-node data platform with scenario and custom-fault signals |
| Observe and detect | Agent execution trace validates anomaly magnitude, baseline delta, and lineage |
| Investigate and diagnose what, where, and why | Root-cause report includes What / Where / Why, causal timeline, blast radius, and telemetry matrix |
| Confidence and supporting evidence | Calibrated confidence breakdown, explicit uncertainty penalties, and `[RO-xxxx]` evidence citations |
| Read-only against investigated systems | Capability isolation, allowlisted verbs, mutation firewall, HTTP method gate, and tamper-evident SHA-256 audit ledger |
| Remediation recommendation | Prioritized, owner-assigned advisory action generated from the diagnosis and evidence |
| Approval package | `/api/approval-package` and the **Level 2 Approval Gate** console tab contain a tamper-evident package tied to the RCA report |
| Risks and impact | Risk tier/score, inaction risk, mitigations, affected-node count, blast radius, disruption window, and stakeholders |
| Validation and rollback | Canary/staging strategy, pre-checks, measurable exit criteria, abort trigger, and ordered rollback steps |
| Human approval stop | `agentStoppedAtGate=true`, `changesApplied=false`; auto-execution routes return `403 AUTO_EXECUTION_FORBIDDEN_AT_APPROVAL_GATE` |

## Demo

On Windows, double-click `start-demo.bat`. The server opens a local dashboard and selects a fallback port if 8787 is busy.

Run automated checks:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\tests\Run-Tests.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File .\tests\Run-UiE2ETests.ps1
```

The backend suite verifies the full Level 1 flow plus the Level 2 package, its four decision pillars, a recorded human handoff, and the non-bypassable 403 auto-execution block.

## Presentation

After publishing the repository, enable GitHub Pages from the `main` branch and use the Pages URL ending in `/presentation/` as the presentation link. The source is `presentation/index.html`.

## Security note

The optional live LLM setting accepts an API key only during the current browser session. No API key is stored in this repository.
