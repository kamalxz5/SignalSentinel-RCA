# SignalSentinel RCA — Level 2 Design & Demo Guide

## Safety boundary

The product is a decision-support model, not an automation executor. `AgenticRcaEngine` has only a read-only gateway. The Level 2 package builder receives a completed diagnosis and has no platform or connector dependency. Consequently it can create advice but cannot apply it.

## End-to-end workflow

1. The live platform twin emits an abnormal signal.
2. The agent observes, investigates, diagnoses, and creates evidence citations.
3. The Level 2 package converts the diagnosis into one recommended manual action, risk and impact assessment, validation plan, rollback plan, approval checklist, and package integrity hash.
4. The agent stops with `AWAITING_HUMAN_APPROVAL`.
5. A human may record a manual-handoff decision. The app still performs zero changes.

## Demo script (3 minutes)

1. Start the app and select **Schema Drift** or **Late Partition**.
2. Run the investigation and show the evidence, confidence, timeline, and read-only ledger.
3. Open **Level 2 Approval Gate**. Explain the four cards: risk, impact, validation, and rollback.
4. Click **Prove auto-apply is blocked** and show HTTP 403.
5. Optionally record **Approve manual handoff**. Point out that the result explicitly remains `changesApplied=false`.

## Verification claims

`tests/Run-Tests.ps1` covers policy bypass probes, root-cause calibration, HTTP behavior, Level 2 package generation, all four decision pillars, human decision logging, and the hard block on auto-execution.
