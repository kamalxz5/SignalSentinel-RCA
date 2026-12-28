using System;
using System.Collections.Generic;

namespace SignalSentinel
{
    public class PlatformNode
    {
        public string id { get; set; }
        public string name { get; set; }
        public string systemId { get; set; }
        public string layer { get; set; }
        public string role { get; set; }
        public string status { get; set; }
        public List<string> upstreamIds { get; set; }
        public List<string> downstreamIds { get; set; }
        public Dictionary<string, double> metrics { get; set; }
        public Dictionary<string, double> baseline { get; set; }
        public List<double> primarySeries { get; set; }
        public string primaryMetricName { get; set; }
        public string primaryMetricUnit { get; set; }

        public PlatformNode()
        {
            upstreamIds = new List<string>();
            downstreamIds = new List<string>();
            metrics = new Dictionary<string, double>();
            baseline = new Dictionary<string, double>();
            primarySeries = new List<double>();
        }
    }

    public class PlatformEdge
    {
        public string from { get; set; }
        public string to { get; set; }
        public string label { get; set; }
        public string health { get; set; }
    }

    public class AbnormalSignal
    {
        public string signalId { get; set; }
        public string title { get; set; }
        public string sourceNodeId { get; set; }
        public string sourceSystem { get; set; }
        public string metricName { get; set; }
        public double observedValue { get; set; }
        public double baselineMean { get; set; }
        public double baselineStd { get; set; }
        public double zScore { get; set; }
        public double deltaPct { get; set; }
        public string severity { get; set; }
        public string anomalyType { get; set; }
        public string detectedAt { get; set; }
        public List<string> symptoms { get; set; }
        public string scenarioId { get; set; }
        public bool isCustom { get; set; }

        public AbnormalSignal()
        {
            symptoms = new List<string>();
        }
    }

    public class ReadOnlyToolRequest
    {
        public string callId { get; set; }
        public string actor { get; set; }
        public string systemId { get; set; }
        public string operation { get; set; }
        public string targetNodeId { get; set; }
        public string query { get; set; }
        public int limit { get; set; }
        public string reason { get; set; }

        public ReadOnlyToolRequest()
        {
            actor = "agent_investigator";
            limit = 100;
        }
    }

    public class ReadOnlyPolicyResult
    {
        public bool allowed { get; set; }
        public int httpStatus { get; set; }
        public string violationCode { get; set; }
        public string decisionReason { get; set; }
        public string sanitizedQuery { get; set; }
        public int effectiveLimit { get; set; }
        public string policyRuleTriggered { get; set; }
    }

    public class AuditLedgerEntry
    {
        public int seq { get; set; }
        public string timestamp { get; set; }
        public string actor { get; set; }
        public string systemId { get; set; }
        public string operation { get; set; }
        public string query { get; set; }
        public string verdict { get; set; }
        public string violationCode { get; set; }
        public string reason { get; set; }
        public int rowsReturned { get; set; }
        public int durationMs { get; set; }
        public string prevHash { get; set; }
        public string entryHash { get; set; }

        public AuditLedgerEntry Clone()
        {
            return new AuditLedgerEntry
            {
                seq = seq,
                timestamp = timestamp,
                actor = actor,
                systemId = systemId,
                operation = operation,
                query = query,
                verdict = verdict,
                violationCode = violationCode,
                reason = reason,
                rowsReturned = rowsReturned,
                durationMs = durationMs,
                prevHash = prevHash,
                entryHash = entryHash
            };
        }
    }

    public class ToolExecutionResponse
    {
        public string callId { get; set; }
        public bool ok { get; set; }
        public ReadOnlyPolicyResult policy { get; set; }
        public string summary { get; set; }
        public int rowCount { get; set; }
        public Dictionary<string, object> data { get; set; }

        public ToolExecutionResponse()
        {
            data = new Dictionary<string, object>();
        }
    }

    public class HypothesisState
    {
        public string id { get; set; }
        public string title { get; set; }
        public string category { get; set; }
        public string targetNodeId { get; set; }
        public string targetSystem { get; set; }
        public double priorProbability { get; set; }
        public double currentProbability { get; set; }
        public string status { get; set; }
        public List<string> evidenceFor { get; set; }
        public List<string> evidenceAgainst { get; set; }
        public string falsificationReason { get; set; }

        public HypothesisState()
        {
            evidenceFor = new List<string>();
            evidenceAgainst = new List<string>();
            status = "Open";
        }

        public HypothesisState Clone()
        {
            HypothesisState copy = new HypothesisState();
            copy.id = id;
            copy.title = title;
            copy.category = category;
            copy.targetNodeId = targetNodeId;
            copy.targetSystem = targetSystem;
            copy.priorProbability = priorProbability;
            copy.currentProbability = currentProbability;
            copy.status = status;
            copy.evidenceFor = new List<string>(evidenceFor);
            copy.evidenceAgainst = new List<string>(evidenceAgainst);
            copy.falsificationReason = falsificationReason;
            return copy;
        }
    }

    public class InvestigationStep
    {
        public int stepNumber { get; set; }
        public string phase { get; set; }
        public string thought { get; set; }
        public string targetHypothesisId { get; set; }
        public string beliefShiftSummary { get; set; }
        public int durationMs { get; set; }
        public ReadOnlyToolRequest toolCall { get; set; }
        public ReadOnlyPolicyResult policyResult { get; set; }
        public string observationSummary { get; set; }
        public Dictionary<string, object> evidenceData { get; set; }
        public List<HypothesisState> hypothesisSnapshot { get; set; }
        public string timestamp { get; set; }

        public InvestigationStep()
        {
            evidenceData = new Dictionary<string, object>();
            hypothesisSnapshot = new List<HypothesisState>();
        }
    }

    public class ConfidenceBreakdown
    {
        public int overallScore { get; set; }
        public string level { get; set; }
        public int corroborationScore { get; set; }
        public int temporalAlignmentScore { get; set; }
        public int rivalEliminationScore { get; set; }
        public int completenessScore { get; set; }
        public int penaltyPoints { get; set; }
        public List<string> penalties { get; set; }
        public string calibrationNotes { get; set; }

        public ConfidenceBreakdown()
        {
            penalties = new List<string>();
        }
    }

    public class EvidenceCitation
    {
        public string citationId { get; set; }
        public string callId { get; set; }
        public string systemId { get; set; }
        public string claim { get; set; }
        public string finding { get; set; }
        public string weight { get; set; }
        public string query { get; set; }
    }

    public class CausalTimelineEvent
    {
        public string relativeTime { get; set; }
        public string timestamp { get; set; }
        public string nodeId { get; set; }
        public string systemId { get; set; }
        public string eventType { get; set; }
        public string description { get; set; }
    }

    public class BlastRadiusSummary
    {
        public int totalPlatformNodes { get; set; }
        public int affectedNodeCount { get; set; }
        public int criticalNodeCount { get; set; }
        public int degradedNodeCount { get; set; }
        public int impactedEdgeCount { get; set; }
        public string estimatedImpact { get; set; }
        public string propagationPath { get; set; }
        public List<string> affectedNodeIds { get; set; }
        public List<string> healthyUpstreamIds { get; set; }

        public BlastRadiusSummary()
        {
            affectedNodeIds = new List<string>();
            healthyUpstreamIds = new List<string>();
        }
    }

    public class NodeTelemetryDelta
    {
        public string nodeId { get; set; }
        public string nodeName { get; set; }
        public string systemId { get; set; }
        public string status { get; set; }
        public string metricName { get; set; }
        public string unit { get; set; }
        public double baselineValue { get; set; }
        public double observedValue { get; set; }
        public double deltaPct { get; set; }
        public double zScore { get; set; }
        public double latencyMs { get; set; }
        public double errorRatePct { get; set; }
    }

    public class StructuredRemediation
    {
        public string priority { get; set; }
        public string action { get; set; }
        public string ownerTeam { get; set; }
        public string expectedEffect { get; set; }
        public string verificationQuery { get; set; }
        public string verificationSystem { get; set; }
    }

    public class DiagnosisReport
    {
        public string reportId { get; set; }
        public string signalId { get; set; }
        public string engineMode { get; set; }
        public string status { get; set; }
        public string generatedAt { get; set; }
        public int diagnosisDurationMs { get; set; }
        public string symptomNodeId { get; set; }
        public string rootCauseNodeId { get; set; }
        public string rootCauseSystem { get; set; }
        public string rootCauseCategory { get; set; }
        public string executiveSummary { get; set; }
        public string whatWentWrong { get; set; }
        public string whereLocation { get; set; }
        public string whyCausalChain { get; set; }
        public ConfidenceBreakdown confidence { get; set; }
        public BlastRadiusSummary blastRadius { get; set; }
        public List<NodeTelemetryDelta> affectedTelemetry { get; set; }
        public List<EvidenceCitation> supportingEvidence { get; set; }
        public List<HypothesisState> finalHypotheses { get; set; }
        public List<CausalTimelineEvent> timeline { get; set; }
        public List<string> advisoryRemediations { get; set; }
        public List<StructuredRemediation> structuredRemediations { get; set; }
        public List<InvestigationStep> steps { get; set; }
        public Dictionary<string, object> readOnlyCompliance { get; set; }

        public DiagnosisReport()
        {
            blastRadius = new BlastRadiusSummary();
            affectedTelemetry = new List<NodeTelemetryDelta>();
            supportingEvidence = new List<EvidenceCitation>();
            finalHypotheses = new List<HypothesisState>();
            timeline = new List<CausalTimelineEvent>();
            advisoryRemediations = new List<string>();
            structuredRemediations = new List<StructuredRemediation>();
            steps = new List<InvestigationStep>();
            readOnlyCompliance = new Dictionary<string, object>();
        }
    }

    // Level 2: an advisory-only change proposal. Nothing in this model is executable.
    public class ApprovalPackage
    {
        public string packageId { get; set; }
        public string reportId { get; set; }
        public string status { get; set; }
        public bool agentStoppedAtGate { get; set; }
        public bool changesApplied { get; set; }
        public string integrityHash { get; set; }
        public string generatedAt { get; set; }
        public string recommendedAction { get; set; }
        public string ownerTeam { get; set; }
        public Dictionary<string, object> riskAssessment { get; set; }
        public Dictionary<string, object> impactAssessment { get; set; }
        public Dictionary<string, object> validationPlan { get; set; }
        public Dictionary<string, object> rollbackPlan { get; set; }
        public List<string> approvalChecklist { get; set; }
        public List<string> readOnlyEvidenceRefs { get; set; }
        public List<ApprovalDecision> decisionLog { get; set; }

        public ApprovalPackage()
        {
            riskAssessment = new Dictionary<string, object>();
            impactAssessment = new Dictionary<string, object>();
            validationPlan = new Dictionary<string, object>();
            rollbackPlan = new Dictionary<string, object>();
            approvalChecklist = new List<string>();
            readOnlyEvidenceRefs = new List<string>();
            decisionLog = new List<ApprovalDecision>();
        }
    }

    public class ApprovalDecision
    {
        public string decision { get; set; }
        public string decidedBy { get; set; }
        public string note { get; set; }
        public string timestamp { get; set; }
        public string decisionHash { get; set; }
    }

    public class ScenarioDefinition
    {
        public string id { get; set; }
        public string name { get; set; }
        public string shortLabel { get; set; }
        public string category { get; set; }
        public string description { get; set; }
        public string expectedDifficulty { get; set; }
        public string symptomNodeId { get; set; }
        public string rootCauseNodeId { get; set; }
    }
}
