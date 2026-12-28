using System;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;

namespace SignalSentinel
{
    /// <summary>Builds a human-review package only. It deliberately has no connector or mutation dependency.</summary>
    public class RemediationAndApprovalEngine
    {
        public ApprovalPackage Build(DiagnosisReport report)
        {
            if (report == null) throw new ArgumentNullException("report");
            StructuredRemediation lead = report.structuredRemediations.Count > 0 ? report.structuredRemediations[0] : null;
            ApprovalPackage p = new ApprovalPackage();
            p.packageId = "AP-" + report.reportId + "-" + Guid.NewGuid().ToString("N").Substring(0, 6).ToUpperInvariant();
            p.reportId = report.reportId;
            p.status = "AWAITING_HUMAN_APPROVAL";
            p.agentStoppedAtGate = true;
            p.changesApplied = false;
            p.generatedAt = DateTime.UtcNow.ToString("o");
            p.recommendedAction = lead != null ? lead.action : "Review RCA evidence and choose a manual remediation.";
            p.ownerTeam = lead != null ? lead.ownerTeam : "platform-operations";
            int confidence = report.confidence == null ? 0 : report.confidence.overallScore;
            p.riskAssessment["tier"] = confidence < 75 ? "High" : "Medium";
            p.riskAssessment["score"] = confidence < 75 ? 72 : 48;
            p.riskAssessment["inactionRisk"] = "Continued propagation can extend the diagnosed service/data impact.";
            p.riskAssessment["mitigations"] = new List<string> { "Human owner confirms scope", "Use canary or staging first", "Capture pre-change snapshot" };
            p.impactAssessment["blastRadius"] = report.blastRadius == null ? "Not available" : report.blastRadius.estimatedImpact;
            p.impactAssessment["affectedNodes"] = report.blastRadius == null ? 0 : report.blastRadius.affectedNodeCount;
            p.impactAssessment["disruptionWindow"] = "Planned maintenance window; operator-owned";
            p.impactAssessment["stakeholders"] = new List<string> { p.ownerTeam, "data-platform-oncall", "business-service-owner" };
            p.validationPlan["strategy"] = "Staging/canary, then monitored production rollout";
            p.validationPlan["preChecks"] = new List<string> { "Capture configuration/version snapshot", "Confirm alert and rollback owner", "Verify no competing change is active" };
            p.validationPlan["exitCriteria"] = new List<string> { "Primary metric returns toward baseline", "No new error or DLQ growth", "Soak for 30 minutes" };
            p.rollbackPlan["reversibility"] = "Operator-confirmed before execution";
            p.rollbackPlan["trigger"] = "Abort if error rate or primary anomaly worsens during canary";
            p.rollbackPlan["steps"] = new List<string> { "Stop rollout", "Restore captured version/configuration", "Re-run read-only verification", "Escalate to incident owner" };
            p.approvalChecklist.Add("Evidence and confidence reviewed");
            p.approvalChecklist.Add("Risk, impact, validation and rollback reviewed");
            p.approvalChecklist.Add("Named human accepts manual execution responsibility");
            foreach (EvidenceCitation e in report.supportingEvidence) p.readOnlyEvidenceRefs.Add(e.citationId);
            p.integrityHash = Hash(p.packageId + "|" + p.reportId + "|" + p.recommendedAction + "|" + p.generatedAt);
            return p;
        }

        public ApprovalDecision RecordDecision(ApprovalPackage p, string decision, string decidedBy, string note)
        {
            if (p == null) throw new ArgumentNullException("package");
            if (string.IsNullOrWhiteSpace(decision)) throw new ArgumentException("A human decision is required.");
            ApprovalDecision d = new ApprovalDecision();
            d.decision = decision;
            d.decidedBy = string.IsNullOrWhiteSpace(decidedBy) ? "human-operator" : decidedBy;
            d.note = note ?? "";
            d.timestamp = DateTime.UtcNow.ToString("o");
            d.decisionHash = Hash(p.integrityHash + "|" + d.decision + "|" + d.decidedBy + "|" + d.note + "|" + d.timestamp);
            p.decisionLog.Add(d);
            // Approval is a handoff, never execution.
            p.status = decision.Equals("APPROVE_MANUAL_HANDOFF", StringComparison.OrdinalIgnoreCase) ? "APPROVED_FOR_MANUAL_HANDOFF" : "HUMAN_REVIEW_UPDATED";
            p.agentStoppedAtGate = true;
            p.changesApplied = false;
            return d;
        }

        private static string Hash(string s)
        {
            using (SHA256 sha = SHA256.Create())
            {
                byte[] bytes = sha.ComputeHash(Encoding.UTF8.GetBytes(s));
                StringBuilder sb = new StringBuilder();
                foreach (byte b in bytes) sb.Append(b.ToString("x2"));
                return sb.ToString();
            }
        }
    }
}
