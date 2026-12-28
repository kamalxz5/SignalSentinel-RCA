# SignalSentinel RCA — Level 2 Read-Only AI Agentic RCA & Approval Gate

![Level 2](https://img.shields.io/badge/Hackathon-Level%202%20Complete-0ea5e9)
![Safety](https://img.shields.io/badge/Execution-Human%20Approval%20Required-ef4444)
![Verification](https://img.shields.io/badge/Verified-163%20backend%20%7C%2014%20browser%20checks-10b981)

> **Demo in one click:** launch `start-demo.bat`, then select **Judge Demo**. It runs a deterministic incident through RCA and produces an approval package; auto-apply remains blocked by design.

**SignalSentinel RCA** is a zero-dependency, locally runnable Level 2 demo. It takes abnormal live-platform telemetry through **observe → detect → investigate → diagnose → recommend → human approval gate**. The application is strictly read-only: it prepares a manual remediation decision package but never applies changes.

## Architecture & Software Model

![Level 2 architecture](docs/assets/level2-architecture.svg)

```
Web Console (web/index.html, app.js, styles.css)
       │ HTTP / JSON (127.0.0.1:8787)
       ▼
TcpListener API Server (src/HttpApiServer.cs)
   ├── Control Plane ──▶ LivePlatformTwin (10-node DAG, live ticks, 5 scenarios + fault lab)
   └── Agent Plane   ──▶ AgenticRcaEngine (Observe & Detect -> Investigate -> Diagnose)
                                │ (holds ONLY ReadOnlyToolGateway, never LivePlatformTwin)
                                ▼
                         ReadOnlyPolicyGuard (allowlist + SQL/cmd lexer + SHA-256 audit chain)
```

### Level 2: Recommendation & Human Approval Gate

After every diagnosis, `RemediationAndApprovalEngine` creates a SHA-256 integrity-bound approval package with all Level 2 decision pillars:

- risk tier/score, inaction risk, and mitigations;
- operational/business impact and affected-node blast radius;
- staging/canary validation plan with objective exit criteria;
- rollback trigger and ordered rollback steps.

The package status is `AWAITING_HUMAN_APPROVAL`; `agentStoppedAtGate=true` and `changesApplied=false`. The only decision action is an auditable **manual handoff** record. Attempts to call `/api/remediation/execute` or `/api/approval/apply` always return `403 AUTO_EXECUTION_FORBIDDEN_AT_APPROVAL_GATE`.

Packages can be downloaded for a review panel from `/api/approval-package/export?format=markdown` or `?format=json` after an investigation.

### Judge-Ready Visual Proof

The dashboard makes the safety boundary visible rather than leaving it only in source code or documentation.

| Live signal and read-only investigation | Level 2 approval stop gate |
| --- | --- |
| ![Dashboard overview](docs/assets/dashboard-overview.png) | ![Approval gate proof](docs/assets/approval-gate-proof.png) |

The right-hand proof shows `AWAITING_HUMAN_APPROVAL`, `AGENT STOPPED`, `0 CHANGES APPLIED`, and the explicit `403 AUTO_EXECUTION_FORBIDDEN_AT_APPROVAL_GATE` result in one view.

### 1. Three-Layer Read-Only Enforcement
1. **Capability Isolation**: `AgenticRcaEngine` receives ONLY `ReadOnlyToolGateway` and `ReadOnlyPolicyGuard`. It has zero reference to `LivePlatformTwin` or any mutation API.
2. **Pre-Execution Policy Firewall (`ReadOnlyPolicyGuard`)**:
   - Allowlisted systems only (`metrics_prometheus`, `kafka_cdc`, `airflow_spark`, `warehouse_catalog`, `logs_opensearch`, `change_git_ops`).
   - Allowlisted read-only verbs only (`GET_SERIES`, `GET_LINEAGE`, `SELECT`, `DESCRIBE`, `SHOW`, `EXPLAIN`, `TAIL_LOGS`, `INSPECT_CONSUMER`, `INSPECT_DAG`, `LIST_CHANGES`, `DIFF_SCHEMA`, `GET_METRIC`).
   - Lexical & encoding-aware firewall: normalizes Unicode whitespace, blocks zero-width/invisible char obfuscation (`\u200B`, `\uFEFF`, `\u00AD`, `\0`), unquoted URL/hex/`CHAR()`/`\uXXXX` mutation payloads, nested (`/* /* */ */`) and unclosed comment/quote smuggling (`MALFORMED_SYNTAX_BLOCKED`), avoids false positives on string literals or column names like `deleted_count`, blocks multi-statement SQL (`;;` / `; DROP ...`), and clamps `LIMIT <= 500`.
   - HTTP connector endpoints reject any `POST`/`PUT`/`DELETE`/`PATCH` request with `HTTP 403`.
3. **Tamper-Evident Audit Ledger**: Every allowed read and blocked write attempt is linked in an append-only `SHA-256` hash chain (`VerifyAuditIntegrity()`).

### 2. Agentic Reasoning & Calibrated Confidence
- **Phase 1 — Observe & Detect**: Validates anomaly Z-score and baseline delta (`metrics_prometheus`), walks the upstream/downstream lineage graph (`warehouse_catalog`), and scans cluster health to separate the *symptom node* from the *upstream fault boundary*.
- **Phase 2 — Investigate (Hypothesis Loop)**: Maintains Bayesian posterior probabilities across 6 orthogonal failure archetypes (`SchemaCompatibility`, `DataSkewOOM`, `LateArrivingData`, `ResourceContention`, `NetworkTlsDegradation`, `LocalServingRegression`). Iteratively selects high-information-gain read-only probes, records supporting `[RO-xxxx]` citations, and explicitly marks contradicted alternatives as `RuledOut`.
- **Phase 3 — Diagnose & Calibrate**: Produces an **Executive TL;DR**, **What / Where / Why**, **Blast Radius Summary** & interactive **Affected Telemetry Matrix**, relative causal timeline, evidence citations, prioritized remediations with clickable read-only verification queries, and a 4-component calibrated confidence score (`Corroboration /35` + `Temporal /25` + `Rival Elimination /25` + `Completeness /15` minus explicit penalties for missing logs or confounding triggers). Exportable one-click as Markdown (`.md`) or JSON (`.json`).
- **Streamlined Operator UX & Quality Hardening**: Includes one-click Quick Scenario pills (`Auto-diagnose on click`), live investigation step progress bar + prominent **`DIAGNOSIS READY`** completion state, persistent per-button Red-Team probe badges (`BLOCKED 403` / `ALLOWED 200` + `Run All 5 Probes`), sticky Custom Fault **`Reset to Healthy`** reminder + **Auto-reset after diagnosis** option, trace phase filters & belief-shift deltas, static asset caching + GZip compression, 1-click Fault Lab presets, keyboard shortcuts (`I`, `Space`, `1/2/3`, `?`), and an in-app Quick Guide modal.
- **Optional Live LLM Mode (BYOK)**: Supply a Gemini or OpenAI API key in-session to let a live LLM choose the read-only tool calls step-by-step (still gated by `ReadOnlyPolicyGuard`).

### 3. Included Scenarios
1. **Silent Schema Drift & DLQ Surge** (`scn_schema_drift`) — Non-backward-compatible `discount_cents` change diverts 42.3% of events to `orders.dlq` while Kafka consumer lag stays ~0.
2. **Hot-Key Data Skew & Spark OOM Cascade** (`scn_hotkey_skew`) — Bot burst floods partition 7 (94% traffic), causing 48.6GB shuffle spill and Spark Executor `ExitCode 137` OOMs.
3. **Late Upstream Partition & Silent Left-Join Zeroing** (`scn_late_partition`) — Partner SFTP HTTP 429 stalls `erp_cost_sync` while `dbt_core_marts` runs green with freshness check disabled.
4. **Analytics Lock Contention & CDC Retry Storm** (`scn_replica_lock`) — Unindexed ad-hoc queries hold 85/100 replica pool connections, triggering Debezium timeouts and a 200ms worker retry storm.
5. **Ambiguous Edge Drop (Calibration Test)** (`scn_partial_evidence`) — Log-shipper drops 62% of logs while TLS degradation and a concurrent config change overlap, demonstrating honest ~60–68% Moderate confidence with explicit penalties.

## Running on Windows (Zero Dependencies)

Double-click **`start-demo.bat`**, or run in PowerShell:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\Start-Server.ps1 -Port 8787 -OpenBrowser
```

Then open the displayed local URL (defaults to `http://127.0.0.1:8787/`; if port `8787` is busy, `Start-Server.ps1` automatically binds the next free fallback port and prints + opens the active URL).

## Running Automated Verification Tests

```powershell
# Backend security, Bayesian calibration, PDF/Markdown/JSON export & HTTP API suite
powershell -NoProfile -ExecutionPolicy Bypass -File .\tests\Run-Tests.ps1

# Zero-dependency live real-browser UI E2E suite (Headless Microsoft Edge / Chrome CDP)
powershell -NoProfile -ExecutionPolicy Bypass -File .\tests\Run-UiE2ETests.ps1

# Optional Node.js Playwright CI suite (after installing Node.js + npm install)
npx playwright test
```
