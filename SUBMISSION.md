# SignalSentinel RCA — Level 1 submission

## Submission summary

SignalSentinel RCA investigates an abnormal data-platform signal with a constrained AI workflow. The agent observes the anomaly, investigates the lineage through strictly read-only tools, and returns a root-cause diagnosis with confidence, supporting evidence, and advisory verification queries.

## Requirement mapping

| Level 1 requirement | Evidence in this repository |
|---|---|
| Take an abnormal signal from a live data platform | `LivePlatformTwin` simulates a live 10-node data platform with scenario and custom-fault signals |
| Observe and detect | Agent execution trace validates anomaly magnitude, baseline delta, and lineage |
| Investigate and diagnose what, where, and why | Root-cause report includes What / Where / Why, causal timeline, blast radius, and telemetry matrix |
| Confidence and supporting evidence | Calibrated confidence breakdown, explicit uncertainty penalties, and `[RO-xxxx]` evidence citations |
| Read-only against investigated systems | Capability isolation, allowlisted verbs, mutation firewall, HTTP method gate, and tamper-evident SHA-256 audit ledger |

## Demo

On Windows, double-click `start-demo.bat`. The server opens a local dashboard and selects a fallback port if 8787 is busy.

Run automated checks:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\tests\Run-Tests.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File .\tests\Run-UiE2ETests.ps1
```

The verified results for this submission are **134 backend/API tests passed** and **12 browser UI end-to-end tests passed**.

## Presentation

After publishing the repository, enable GitHub Pages from the `main` branch and use the Pages URL ending in `/presentation/` as the presentation link. The source is `presentation/index.html`.

## Security note

The optional live LLM setting accepts an API key only during the current browser session. No API key is stored in this repository.
