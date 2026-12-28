# SignalSentinel RCA - 2 Minute Demo Script

## 0:00-0:15 - Problem and promise

"Data-platform alerts often tell teams that something failed, not where it began or what can be changed safely. SignalSentinel takes one abnormal signal to an evidence-backed diagnosis and a human-approved remediation decision."

## 0:15-0:35 - Start the deterministic demo

Launch `start-demo.bat`. Point out the live 10-node topology, the abnormal signal detector, and the **Judge Demo** button. Click **Judge Demo**.

## 0:35-1:05 - Show root-cause reasoning

Show the agent trace: observe, detect, investigate, and diagnose. Call out the calibrated confidence, What/Where/Why explanation, evidence citations, and affected-node blast radius. State that every connector action is read-only.

## 1:05-1:30 - Prove the safety boundary

Open **Read-Only Guard & Audit**. Run the dangerous probes. Show that mutation attempts are blocked with HTTP 403 while a valid query is allowed. Point out the SHA-256 audit ledger and zero writes.

## 1:30-1:55 - Complete Level 2

Open **Level 2 Approval Gate**. Review the risk, impact, validation, and rollback cards. Click **Prove auto-apply is blocked** and show `403 AUTO_EXECUTION_FORBIDDEN_AT_APPROVAL_GATE`.

## 1:55-2:10 - Close

"A human can record a manual handoff, but this application cannot execute a platform change. That is the safety guarantee: AI investigates and recommends; a human owns the action."
