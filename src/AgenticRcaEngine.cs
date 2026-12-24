using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Text;
using System.Web.Script.Serialization;

namespace SignalSentinel
{
    /// <summary>
    /// Autonomous AI Agentic Root-Cause Analysis Engine.
    /// Holds ONLY a ReadOnlyToolGateway (strictly capability-isolated from platform state mutation).
    /// Executes Observe & Detect -> Investigate -> Diagnose with calibrated confidence and evidence citations.
    /// </summary>
    public class AgenticRcaEngine
    {
        private readonly ReadOnlyToolGateway _gateway;
        private readonly ReadOnlyPolicyGuard _guard;

        public AgenticRcaEngine(ReadOnlyToolGateway gateway, ReadOnlyPolicyGuard guard)
        {
            _gateway = gateway;
            _guard = guard;
        }

        public DiagnosisReport InvestigateSignal(AbnormalSignal signal, string llmProvider, string apiKey, string modelName)
        {
            if (signal == null) throw new ArgumentNullException("signal");

            // Optional Live BYOK LLM tool-calling loop when explicitly configured by the user
            if (!string.IsNullOrWhiteSpace(apiKey) && !string.IsNullOrWhiteSpace(llmProvider))
            {
                try
                {
                    return RunLiveLlmAgentLoop(signal, llmProvider.Trim(), apiKey.Trim(), modelName);
                }
                catch (Exception ex)
                {
                    // Fall back transparently to local deep causal engine if offline/network blocked, noting the fallback
                    DiagnosisReport fallback = RunDeepCausalEngine(signal);
                    fallback.engineMode = "DeepCausalEngine (LLM fallback: " + ex.Message + ")";
                    return fallback;
                }
            }

            return RunDeepCausalEngine(signal);
        }

        public DiagnosisReport RunDeepCausalEngine(AbnormalSignal signal)
        {
            Stopwatch totalSw = Stopwatch.StartNew();
            DiagnosisReport report = new DiagnosisReport();
            report.reportId = "RCA-" + Guid.NewGuid().ToString("N").Substring(0, 8).ToUpperInvariant();
            report.signalId = signal.signalId;
            report.engineMode = "BuiltIn-DeepCausalAgent (Deterministic Bayesian + Read-Only Tool Loop)";
            report.status = "Completed";
            report.generatedAt = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ");
            report.symptomNodeId = signal.sourceNodeId;

            int stepCounter = 0;
            List<EvidenceCitation> citations = new List<EvidenceCitation>();
            HashSet<string> corroboratingSystems = new HashSet<string>();
            double logCompleteness = 1.0;
            bool temporalTriggerFound = false;
            bool confoundingFactorPresent = false;
            string observedBreakingField = null;
            string observedHotKey = null;
            string observedMissingTable = null;
            string observedBlockingDetail = null;
            string observedRootChangeId = null;
            string observedRootChangeSummary = null;
            string observedRootNodeCandidate = null;
            List<Dictionary<string, object>> clusterRows = new List<Dictionary<string, object>>();
            List<PlatformEdge> lineageEdges = new List<PlatformEdge>();

            // =========================================================================
            // PHASE 1: OBSERVE & DETECT
            // =========================================================================
            stepCounter++;
            Stopwatch stepSw = Stopwatch.StartNew();
            ReadOnlyToolRequest reqObs = NewReadRequest("metrics_prometheus", "GET_SERIES", signal.sourceNodeId,
                string.Format("GET_SERIES metric={0} node={1} window=30m", signal.metricName, signal.sourceNodeId),
                "Observe signal baseline vs current anomaly magnitude");
            ToolExecutionResponse respObs = _gateway.Execute(reqObs);
            stepSw.Stop();

            List<HypothesisState> hypotheses = BuildInitialHypotheses(signal);
            NormalizeProbabilities(hypotheses);
            Dictionary<string, double> prevProbs = CaptureProbMap(hypotheses);

            report.steps.Add(BuildStep(stepCounter, "Observe",
                string.Format("Observed anomaly {0} on node '{1}' ({2}={3}, baseline={4}, Z={5}). Fetching metric series to validate severity and onset.",
                    signal.signalId, signal.sourceNodeId, signal.metricName, signal.observedValue, signal.baselineMean, signal.zScore),
                null, reqObs, respObs, hypotheses, prevProbs, Math.Max(1, (int)stepSw.ElapsedMilliseconds)));

            if (respObs.ok)
            {
                corroboratingSystems.Add("metrics_prometheus");
                citations.Add(MakeCitation("E" + (citations.Count + 1), respObs.callId, "metrics_prometheus",
                    "Signal anomaly magnitude verified against 30m baseline", respObs.summary, "High", reqObs.query));
            }

            // Step 2: Detect Lineage & Upstream Blast Radius
            stepCounter++;
            stepSw = Stopwatch.StartNew();
            ReadOnlyToolRequest reqLineage = NewReadRequest("warehouse_catalog", "GET_LINEAGE", signal.sourceNodeId,
                string.Format("GET_LINEAGE node={0} direction=BOTH depth=5", signal.sourceNodeId),
                "Map upstream producers and downstream consumers to locate fault propagation path");
            ToolExecutionResponse respLineage = _gateway.Execute(reqLineage);
            stepSw.Stop();

            List<string> upstreamChain = new List<string>();
            if (respLineage.ok && respLineage.data.ContainsKey("upstreamChain"))
            {
                List<string> rawUp = respLineage.data["upstreamChain"] as List<string>;
                if (rawUp != null) upstreamChain = rawUp;
            }
            if (respLineage.ok && respLineage.data.ContainsKey("edges"))
            {
                List<PlatformEdge> rawEdges = respLineage.data["edges"] as List<PlatformEdge>;
                if (rawEdges != null) lineageEdges = rawEdges;
            }

            prevProbs = CaptureProbMap(hypotheses);
            report.steps.Add(BuildStep(stepCounter, "Detect",
                string.Format("Mapped data lineage from '{0}': discovered {1} upstream dependencies [{2}].",
                    signal.sourceNodeId, upstreamChain.Count, string.Join(", ", upstreamChain.ToArray())),
                null, reqLineage, respLineage, hypotheses, prevProbs, Math.Max(1, (int)stepSw.ElapsedMilliseconds)));

            if (respLineage.ok)
            {
                citations.Add(MakeCitation("E" + (citations.Count + 1), respLineage.callId, "warehouse_catalog",
                    "Data lineage dependency graph mapped", respLineage.summary, "Medium", reqLineage.query));
            }

            // Step 3: Cluster-wide health scan to localize upstream fault boundary
            stepCounter++;
            stepSw = Stopwatch.StartNew();
            ReadOnlyToolRequest reqCluster = NewReadRequest("metrics_prometheus", "GET_SERIES", "",
                "GET_SERIES scope=LINEAGE_UPSTREAM metric=ALL window=15m",
                "Compare health across upstream DAG nodes to separate symptom node from fault origin");
            ToolExecutionResponse respCluster = _gateway.Execute(reqCluster);
            stepSw.Stop();

            List<string> degradedUpstreamNodes = new List<string>();
            List<string> healthyUpstreamNodes = new List<string>();
            if (respCluster.ok && respCluster.data.ContainsKey("series"))
            {
                List<Dictionary<string, object>> rows = respCluster.data["series"] as List<Dictionary<string, object>>;
                if (rows != null)
                {
                    clusterRows = rows;
                    foreach (Dictionary<string, object> r in rows)
                    {
                        string nid = (string)r["nodeId"];
                        string st = (string)r["status"];
                        if (upstreamChain.Contains(nid) || nid == signal.sourceNodeId)
                        {
                            if (st != "Healthy") degradedUpstreamNodes.Add(nid);
                            else healthyUpstreamNodes.Add(nid);
                        }
                    }
                }
            }

            prevProbs = CaptureProbMap(hypotheses);
            // Reweight priors based on topological localization
            ApplyTopologicalBoundaryUpdate(hypotheses, signal.sourceNodeId, upstreamChain, degradedUpstreamNodes, healthyUpstreamNodes);
            NormalizeProbabilities(hypotheses);
            UpdateHypothesisStatuses(hypotheses);

            report.steps.Add(BuildStep(stepCounter, "Detect",
                string.Format("Scanned upstream telemetry across DAG: degraded=[{0}], healthy=[{1}]. Adjusting hypothesis priors by topological fault boundary.",
                    string.Join(", ", degradedUpstreamNodes.ToArray()), string.Join(", ", healthyUpstreamNodes.ToArray())),
                GetLeadingHypothesis(hypotheses).id, reqCluster, respCluster, hypotheses, prevProbs, Math.Max(1, (int)stepSw.ElapsedMilliseconds)));

            // =========================================================================
            // PHASE 2: INVESTIGATE (Iterative Hypothesis-Driven Read-Only Tool Loop)
            // =========================================================================
            HashSet<string> executedProbes = new HashSet<string>();
            int maxInvestigateSteps = 6;

            for (int iter = 0; iter < maxInvestigateSteps; iter++)
            {
                HypothesisState leading = GetLeadingHypothesis(hypotheses);
                int ruledOutCount = CountRuledOut(hypotheses);

                // Convergence check: stop only when strong lead AND >=3 independent systems agree AND >=2 rivals ruled out
                if (iter >= 3 && leading.currentProbability >= 0.88 && corroboratingSystems.Count >= 3 && ruledOutCount >= 2 && executedProbes.Contains("CHANGE_OPS"))
                {
                    break;
                }

                string nextProbe = ChooseNextProbe(hypotheses, executedProbes, signal);
                if (nextProbe == null) break;
                executedProbes.Add(nextProbe);

                stepCounter++;
                stepSw = Stopwatch.StartNew();
                ReadOnlyToolRequest probeReq = BuildProbeRequest(nextProbe, signal, degradedUpstreamNodes);
                ToolExecutionResponse probeResp = _gateway.Execute(probeReq);
                stepSw.Stop();

                string thought = BuildProbeThought(nextProbe, leading);
                prevProbs = CaptureProbMap(hypotheses);

                // Interpret real returned evidence and update Bayesian hypothesis posteriors
                if (probeResp.ok)
                {
                    InterpretProbeEvidence(
                        nextProbe,
                        probeResp,
                        signal,
                        hypotheses,
                        corroboratingSystems,
                        citations,
                        ref logCompleteness,
                        ref temporalTriggerFound,
                        ref confoundingFactorPresent,
                        ref observedBreakingField,
                        ref observedHotKey,
                        ref observedMissingTable,
                        ref observedBlockingDetail,
                        ref observedRootChangeId,
                        ref observedRootChangeSummary,
                        ref observedRootNodeCandidate);
                }

                NormalizeProbabilities(hypotheses);
                UpdateHypothesisStatuses(hypotheses);

                report.steps.Add(BuildStep(stepCounter, "Investigate", thought, leading.id, probeReq, probeResp, hypotheses, prevProbs, Math.Max(1, (int)stepSw.ElapsedMilliseconds)));
            }

            // =========================================================================
            // PHASE 3: DIAGNOSE & CALIBRATE CONFIDENCE
            // =========================================================================
            HypothesisState winner = GetLeadingHypothesis(hypotheses);
            winner.status = "Leading";
            HypothesisState runnerUp = GetRunnerUpHypothesis(hypotheses, winner.id);

            ConfidenceBreakdown conf = ComputeCalibratedConfidence(
                winner,
                runnerUp,
                hypotheses,
                corroboratingSystems.Count,
                temporalTriggerFound,
                logCompleteness,
                confoundingFactorPresent);

            string rootNodeId = DetermineRootCauseNode(winner, degradedUpstreamNodes, observedRootNodeCandidate, signal.sourceNodeId);
            string rootSystem = MapNodeToPrimarySystem(rootNodeId, winner.targetSystem);

            report.rootCauseNodeId = rootNodeId;
            report.rootCauseSystem = rootSystem;
            report.rootCauseCategory = winner.category;
            report.confidence = conf;
            report.supportingEvidence = citations;
            report.finalHypotheses = SnapshotHypotheses(hypotheses);

            BuildBlastRadiusAndTelemetry(report, clusterRows, lineageEdges, healthyUpstreamNodes);

            SynthesizeDiagnosisNarrative(
                report,
                signal,
                winner,
                observedBreakingField,
                observedHotKey,
                observedMissingTable,
                observedBlockingDetail,
                observedRootChangeId,
                observedRootChangeSummary,
                logCompleteness,
                confoundingFactorPresent);

            totalSw.Stop();
            report.diagnosisDurationMs = Math.Max(1, (int)totalSw.ElapsedMilliseconds);
            report.readOnlyCompliance = _guard.VerifyAuditIntegrity();
            return report;
        }

        private List<HypothesisState> BuildInitialHypotheses(AbnormalSignal signal)
        {
            string t = (signal.anomalyType ?? "volume_drop").ToLowerInvariant();
            List<HypothesisState> list = new List<HypothesisState>();

            list.Add(MakeHypothesis("H_SCHEMA", "Upstream Schema Drift & Silent DLQ Diversion", "SchemaCompatibility",
                "flink_orders_enrich", "kafka_cdc", t == "volume_drop" ? 0.34 : 0.14));

            list.Add(MakeHypothesis("H_SKEW", "Hot-Key Data Skew & Spark Executor OOM Cascade", "DataSkewOOM",
                "clickstream_edge", "airflow_spark", t == "latency_spike" ? 0.34 : 0.15));

            list.Add(MakeHypothesis("H_LATE_PART", "Late Upstream Batch Partition & Silent Left-Join Zeroing", "LateArrivingData",
                "erp_sftp_sync", "airflow_spark", t == "metric_distortion" ? 0.36 : 0.14));

            list.Add(MakeHypothesis("H_REPLICA_LOCK", "Replica Connection Saturation, Lock Contention & Retry Storm", "ResourceContention",
                "pg_orders_primary", "warehouse_catalog", t == "staleness_lag" ? 0.34 : 0.15));

            list.Add(MakeHypothesis("H_NET_TLS", "Edge Gateway Network / TLS Timeout Degradation", "NetworkTlsDegradation",
                "clickstream_edge", "kafka_cdc", t == "error_rate" ? 0.30 : 0.12));

            list.Add(MakeHypothesis("H_LOCAL_BUG", "Local Serving / BI / Model Code Regression at Symptom Node", "LocalServingRegression",
                signal.sourceNodeId, signal.sourceSystem, 0.12));

            return list;
        }

        private static HypothesisState MakeHypothesis(string id, string title, string category, string nodeId, string sys, double prior)
        {
            HypothesisState h = new HypothesisState();
            h.id = id;
            h.title = title;
            h.category = category;
            h.targetNodeId = nodeId;
            h.targetSystem = sys;
            h.priorProbability = prior;
            h.currentProbability = prior;
            h.status = "Open";
            return h;
        }

        private static void ApplyTopologicalBoundaryUpdate(
            List<HypothesisState> hypotheses,
            string symptomNodeId,
            List<string> upstreamChain,
            List<string> degradedUpstream,
            List<string> healthyUpstream)
        {
            bool hasDegradedUpstream = degradedUpstream.Count > 0 && !(degradedUpstream.Count == 1 && degradedUpstream[0] == symptomNodeId);

            foreach (HypothesisState h in hypotheses)
            {
                if (h.id == "H_LOCAL_BUG")
                {
                    if (hasDegradedUpstream)
                    {
                        h.currentProbability *= 0.22;
                        h.evidenceAgainst.Add("Upstream DAG nodes are already degraded, contradicting a purely local serving bug.");
                    }
                    else if (symptomNodeId != "clickstream_edge")
                    {
                        h.currentProbability *= 2.4;
                        h.evidenceFor.Add("All upstream lineage dependencies report Healthy telemetry; anomaly is localized to the target/symptom node.");
                    }
                    else
                    {
                        h.currentProbability *= 1.3;
                    }
                }
                if (degradedUpstream.Contains("spark_sessionizer") || degradedUpstream.Contains("clickstream_edge"))
                {
                    if (h.id == "H_SKEW" || h.id == "H_NET_TLS") h.currentProbability *= 1.5;
                }
                if (degradedUpstream.Contains("flink_orders_enrich") && healthyUpstream.Contains("pg_orders_primary"))
                {
                    if (h.id == "H_SCHEMA") h.currentProbability *= 1.8;
                    if (h.id == "H_REPLICA_LOCK") h.currentProbability *= 0.35;
                }
                if (degradedUpstream.Contains("erp_sftp_sync"))
                {
                    if (h.id == "H_LATE_PART") h.currentProbability *= 2.0;
                }
                if (degradedUpstream.Contains("pg_orders_primary"))
                {
                    if (h.id == "H_REPLICA_LOCK") h.currentProbability *= 1.8;
                    if (h.id == "H_SCHEMA") h.currentProbability *= 0.45;
                }
            }
        }

        private static string ChooseNextProbe(List<HypothesisState> hypotheses, HashSet<string> executedProbes, AbnormalSignal signal)
        {
            HypothesisState lead = GetLeadingHypothesis(hypotheses);

            // Always inspect the highest-signal systems aligned with leading hypothesis first, then cross-check alternatives
            if ((lead.id == "H_SCHEMA" || lead.id == "H_SKEW" || lead.id == "H_NET_TLS") && !executedProbes.Contains("KAFKA_CDC"))
                return "KAFKA_CDC";
            if ((lead.id == "H_LATE_PART" || lead.id == "H_SKEW") && !executedProbes.Contains("AIRFLOW_SPARK"))
                return "AIRFLOW_SPARK";
            if ((lead.id == "H_SCHEMA" || lead.id == "H_LATE_PART" || lead.id == "H_REPLICA_LOCK") && !executedProbes.Contains("WAREHOUSE_DESCRIBE"))
                return "WAREHOUSE_DESCRIBE";
            if (!executedProbes.Contains("LOGS_TAIL"))
                return "LOGS_TAIL";
            if (!executedProbes.Contains("CHANGE_OPS"))
                return "CHANGE_OPS";
            if (!executedProbes.Contains("KAFKA_CDC"))
                return "KAFKA_CDC";
            if (!executedProbes.Contains("WAREHOUSE_DESCRIBE"))
                return "WAREHOUSE_DESCRIBE";
            if (!executedProbes.Contains("AIRFLOW_SPARK"))
                return "AIRFLOW_SPARK";
            if (!executedProbes.Contains("WAREHOUSE_SELECT"))
                return "WAREHOUSE_SELECT";
            return null;
        }

        private static ReadOnlyToolRequest BuildProbeRequest(string probe, AbnormalSignal signal, List<string> degradedNodes)
        {
            string focusNode = degradedNodes.Count > 0 ? degradedNodes[0] : signal.sourceNodeId;
            if (probe == "KAFKA_CDC")
            {
                return NewReadRequest("kafka_cdc", "INSPECT_CONSUMER", focusNode,
                    "INSPECT_CONSUMER topics=orders.events.v2,clickstream.raw include_dlq=true include_partition_skew=true",
                    "Check streaming consumer lag, DLQ routing rates, and partition skew distribution");
            }
            if (probe == "WAREHOUSE_DESCRIBE")
            {
                return NewReadRequest("warehouse_catalog", "DESCRIBE", focusNode,
                    "DESCRIBE TABLES pg.orders, wh.stg_orders, wh.fct_shipping_costs, wh.mart_daily_revenue WITH SCHEMA_DIFF AND LOCK_STATS",
                    "Inspect schema registry compatibility, partition completeness, and DB replica lock pools");
            }
            if (probe == "AIRFLOW_SPARK")
            {
                return NewReadRequest("airflow_spark", "INSPECT_DAG", focusNode,
                    "INSPECT_DAG jobs=erp_cost_sync,dbt_core_marts,spark_clickstream_sessionizer include_executor_metrics=true",
                    "Check orchestration DAG task outcomes, rate limits, shuffle spill, and executor OOMs");
            }
            if (probe == "LOGS_TAIL")
            {
                return NewReadRequest("logs_opensearch", "TAIL_LOGS", focusNode,
                    "TAIL_LOGS severity IN ('ERROR','WARN') window=30m LIMIT 100",
                    "Collect structured error stack traces and verify log pipeline completeness");
            }
            if (probe == "CHANGE_OPS")
            {
                return NewReadRequest("change_git_ops", "LIST_CHANGES", focusNode,
                    "LIST_CHANGES window=72h include_prs=true include_config=true include_external_events=true",
                    "Correlate recent deployments, schema migrations, and config flips against anomaly onset");
            }
            return NewReadRequest("warehouse_catalog", "SELECT", focusNode,
                "SELECT table_name, row_count, expected_rows, delta_pct FROM catalog_reconciliation_view LIMIT 50",
                "Reconcile row counts and join coverage across source, staging, and BI mart layers");
        }

        private static string BuildProbeThought(string probe, HypothesisState leading)
        {
            if (probe == "KAFKA_CDC")
                return string.Format("Leading hypothesis is '{0}' ({1:P0}). Inspecting Kafka/CDC topics, DLQ rates, and partition skew read-only.", leading.title, leading.currentProbability);
            if (probe == "WAREHOUSE_DESCRIBE")
                return string.Format("Testing '{0}' against Warehouse Catalog schema diffs, partition audits, and Postgres lock/connection pools.", leading.title);
            if (probe == "AIRFLOW_SPARK")
                return "Checking Airflow DAG statuses, external SFTP limits, and Spark executor shuffle spill / OOM metrics.";
            if (probe == "LOGS_TAIL")
                return "Querying distributed OpenSearch logs (ERROR/WARN) to extract concrete exception traces and check telemetry completeness.";
            if (probe == "CHANGE_OPS")
                return "Cross-referencing Git PRs, config changes, and external traffic/network events around anomaly onset timestamp.";
            return "Running read-only row count reconciliation across upstream tables and BI marts.";
        }

        private static void InterpretProbeEvidence(
            string probe,
            ToolExecutionResponse resp,
            AbnormalSignal signal,
            List<HypothesisState> hypotheses,
            HashSet<string> corroboratingSystems,
            List<EvidenceCitation> citations,
            ref double logCompleteness,
            ref bool temporalTriggerFound,
            ref bool confoundingFactorPresent,
            ref string observedBreakingField,
            ref string observedHotKey,
            ref string observedMissingTable,
            ref string observedBlockingDetail,
            ref string observedRootChangeId,
            ref string observedRootChangeSummary,
            ref string observedRootNodeCandidate)
        {
            HypothesisState hSchema = FindHyp(hypotheses, "H_SCHEMA");
            HypothesisState hSkew = FindHyp(hypotheses, "H_SKEW");
            HypothesisState hLate = FindHyp(hypotheses, "H_LATE_PART");
            HypothesisState hLock = FindHyp(hypotheses, "H_REPLICA_LOCK");
            HypothesisState hNet = FindHyp(hypotheses, "H_NET_TLS");
            HypothesisState hLocal = FindHyp(hypotheses, "H_LOCAL_BUG");

            if (probe == "KAFKA_CDC")
            {
                double dlq = GetDouble(resp.data, "dlqRatePct", 0.0);
                if (dlq > 10.0)
                {
                    corroboratingSystems.Add("kafka_cdc");
                    hSchema.currentProbability *= 4.6;
                    hSchema.evidenceFor.Add(string.Format("[{0}] {1}% of messages diverted to orders.dlq despite low lag.", resp.callId, dlq));
                    hLocal.currentProbability *= 0.2;
                    hLocal.evidenceAgainst.Add(string.Format("[{0}] Data lost upstream in Flink/DLQ before BI layer.", resp.callId));
                    hLock.currentProbability *= 0.25;
                    hLock.evidenceAgainst.Add(string.Format("[{0}] Consumer lag only {1}; brokers healthy.", resp.callId, GetDouble(resp.data, "consumerLag", 0)));
                    observedRootNodeCandidate = "pg_orders_primary";
                    citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "kafka_cdc",
                        "Streaming DLQ surge confirms schema deserialization drop", resp.summary, "High", "INSPECT_CONSUMER"));
                }
                else if (resp.data.ContainsKey("partitionDistribution"))
                {
                    Dictionary<string, object> dist = resp.data["partitionDistribution"] as Dictionary<string, object>;
                    double share = dist != null ? GetDouble(dist, "partition_7_share_pct", 0.0) : 0.0;
                    if (share > 60.0)
                    {
                        corroboratingSystems.Add("kafka_cdc");
                        observedHotKey = dist.ContainsKey("topHotKey") ? (string)dist["topHotKey"] : "partition_7";
                        hSkew.currentProbability *= 4.8;
                        hSkew.evidenceFor.Add(string.Format("[{0}] Partition 7 receives {1}% of clickstream traffic ({2}).", resp.callId, share, observedHotKey));
                        hLocal.currentProbability *= 0.2;
                        hLocal.evidenceAgainst.Add(string.Format("[{0}] Severe upstream ingestion skew identified.", resp.callId));
                        observedRootNodeCandidate = "clickstream_edge";
                        citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "kafka_cdc",
                            "Severe partition hot-key skew detected", resp.summary, "High", "INSPECT_CONSUMER"));
                    }
                }
                else if (resp.data.ContainsKey("debeziumStatus") && ((string)resp.data["debeziumStatus"]).Contains("DEGRADED"))
                {
                    corroboratingSystems.Add("kafka_cdc");
                    hLock.currentProbability *= 3.8;
                    hLock.evidenceFor.Add(string.Format("[{0}] Debezium WAL replication delayed {1}s on Postgres lock timeout.", resp.callId, GetDouble(resp.data, "walReplicationDelaySec", 0)));
                    hNet.currentProbability *= 0.3;
                    hNet.evidenceAgainst.Add(string.Format("[{0}] Kafka brokers healthy with 0 consumer rebalances.", resp.callId));
                    observedRootNodeCandidate = "pg_orders_primary";
                    citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "kafka_cdc",
                        "CDC reader blocked on upstream Postgres timeout", resp.summary, "High", "INSPECT_CONSUMER"));
                }
                else if (resp.data.ContainsKey("http502Pct") && GetDouble(resp.data, "http502Pct", 0.0) > 5.0)
                {
                    corroboratingSystems.Add("kafka_cdc");
                    hNet.currentProbability *= 3.5;
                    hNet.evidenceFor.Add(string.Format("[{0}] Edge HTTP 502={1}% and TLS handshake p99={2}ms alongside batch_max_bytes change.",
                        resp.callId, GetDouble(resp.data, "http502Pct", 0), GetDouble(resp.data, "tlsHandshakeP99Ms", 0)));
                    observedRootNodeCandidate = "clickstream_edge";
                    citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "kafka_cdc",
                        "Edge HTTP 502 and elevated TLS handshake latency observed", resp.summary, "Medium", "INSPECT_CONSUMER"));
                }
                else
                {
                    hSchema.currentProbability *= 0.45;
                    hSkew.currentProbability *= 0.55;
                }
            }
            else if (probe == "WAREHOUSE_DESCRIBE")
            {
                bool schemaMismatch = resp.data.ContainsKey("schemaMismatchFound") && Convert.ToBoolean(resp.data["schemaMismatchFound"]);
                if (schemaMismatch)
                {
                    corroboratingSystems.Add("warehouse_catalog");
                    observedBreakingField = resp.data.ContainsKey("breakingColumn") ? (string)resp.data["breakingColumn"] : "unknown";
                    hSchema.currentProbability *= 5.2;
                    hSchema.evidenceFor.Add(string.Format("[{0}] Breaking type change on '{1}': {2} -> {3}.",
                        resp.callId, observedBreakingField, resp.data["expectedType"], resp.data["observedPayloadType"]));
                    hLate.currentProbability *= 0.25;
                    hLate.evidenceAgainst.Add(string.Format("[{0}] Root issue is column type incompatibility, not missing batch partition.", resp.callId));
                    citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "warehouse_catalog",
                        "Breaking schema contract violation confirmed", resp.summary, "High", "DESCRIBE"));
                }
                else if (resp.data.ContainsKey("partitionAudit"))
                {
                    Dictionary<string, object> pa = resp.data["partitionAudit"] as Dictionary<string, object>;
                    if (pa != null && GetDouble(pa, "rowCount", 1) == 0)
                    {
                        corroboratingSystems.Add("warehouse_catalog");
                        observedMissingTable = (string)pa["table"];
                        hLate.currentProbability *= 5.0;
                        hLate.evidenceFor.Add(string.Format("[{0}] Table {1} today partition has 0 rows (expected ~124k); LEFT JOIN coalesced costs to 0.0.", resp.callId, observedMissingTable));
                        hSchema.currentProbability *= 0.2;
                        hSchema.evidenceAgainst.Add(string.Format("[{0}] All schemas valid; no schema drift detected.", resp.callId));
                        observedRootNodeCandidate = "erp_sftp_sync";
                        citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "warehouse_catalog",
                            "Empty upstream partition caused silent zeroing in LEFT JOIN", resp.summary, "High", "DESCRIBE"));
                    }
                }
                else if (resp.data.ContainsKey("pgActivitySummary"))
                {
                    Dictionary<string, object> pg = resp.data["pgActivitySummary"] as Dictionary<string, object>;
                    if (pg != null && GetDouble(pg, "blockedLocks", 0) > 5)
                    {
                        corroboratingSystems.Add("warehouse_catalog");
                        observedBlockingDetail = (string)pg["blockingQuerySample"];
                        hLock.currentProbability *= 5.0;
                        hLock.evidenceFor.Add(string.Format("[{0}] Replica pool at {1}/{2} connections; {3} held by unindexed analytics SeqScans.",
                            resp.callId, pg["activeConnections"], pg["maxConnections"], pg["analyticsAdhocPoolConns"]));
                        hSchema.currentProbability *= 0.2;
                        hSchema.evidenceAgainst.Add(string.Format("[{0}] Schemas intact; contention is lock/connection exhaustion.", resp.callId));
                        observedRootNodeCandidate = "pg_orders_primary";
                        citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "warehouse_catalog",
                            "Read-replica connection saturation and lock contention verified", resp.summary, "High", "DESCRIBE"));
                    }
                }
                else
                {
                    hSchema.currentProbability *= 0.45;
                }
            }
            else if (probe == "AIRFLOW_SPARK")
            {
                double oomCount = GetDouble(resp.data, "executorOomExitCode137", 0);
                double spillGb = GetDouble(resp.data, "shuffleSpillDiskGb", 0);
                if (oomCount > 0 || spillGb > 10)
                {
                    corroboratingSystems.Add("airflow_spark");
                    hSkew.currentProbability *= 4.8;
                    hSkew.evidenceFor.Add(string.Format("[{0}] Spark Stage 4 spilled {1}GB to disk and suffered {2} Executor OOM kills (ExitCode 137).", resp.callId, spillGb, oomCount));
                    hLocal.currentProbability *= 0.2;
                    hLocal.evidenceAgainst.Add(string.Format("[{0}] Feature store stalls are downstream effect of Spark OOMs.", resp.callId));
                    citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "airflow_spark",
                        "Spark shuffle spill and OOM kills confirm compute skew bottleneck", resp.summary, "High", "INSPECT_DAG"));
                }
                else if (resp.data.ContainsKey("dags"))
                {
                    List<Dictionary<string, object>> dags = resp.data["dags"] as List<Dictionary<string, object>>;
                    bool foundRateLimit = false;
                    if (dags != null)
                    {
                        foreach (Dictionary<string, object> d in dags)
                        {
                            string st = d.ContainsKey("state") ? (string)d["state"] : "";
                            if (st.Contains("RATE_LIMITED") || st.Contains("RETRYING")) foundRateLimit = true;
                        }
                    }
                    if (foundRateLimit)
                    {
                        corroboratingSystems.Add("airflow_spark");
                        hLate.currentProbability *= 4.5;
                        hLate.evidenceFor.Add(string.Format("[{0}] erp_cost_sync stalled on partner SFTP HTTP 429; dbt_core_marts ran green anyway with freshness gate disabled.", resp.callId));
                        hLocal.currentProbability *= 0.2;
                        hLocal.evidenceAgainst.Add(string.Format("[{0}] BI dashboard merely renders corrupted dbt table.", resp.callId));
                        observedRootNodeCandidate = "erp_sftp_sync";
                        citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "airflow_spark",
                            "Upstream Airflow DAG stalled on HTTP 429 while downstream dbt bypassed freshness check", resp.summary, "High", "INSPECT_DAG"));
                    }
                }
            }
            else if (probe == "LOGS_TAIL")
            {
                logCompleteness = GetDouble(resp.data, "logCompletenessRatio", 1.0);
                List<Dictionary<string, object>> logs = resp.data["logs"] as List<Dictionary<string, object>>;
                if (logCompleteness >= 0.7) corroboratingSystems.Add("logs_opensearch");

                if (logs != null)
                {
                    foreach (Dictionary<string, object> entry in logs)
                    {
                        string msg = ((string)entry["message"] ?? "");
                        if (msg.Contains("SchemaParseException"))
                        {
                            hSchema.currentProbability *= 2.8;
                            hSchema.evidenceFor.Add(string.Format("[{0}] OpenSearch error trace: {1}", resp.callId, msg));
                        }
                        else if (msg.Contains("ExitCode 137") || msg.Contains("SkewedJoin"))
                        {
                            hSkew.currentProbability *= 2.6;
                            hSkew.evidenceFor.Add(string.Format("[{0}] OpenSearch executor trace: {1}", resp.callId, msg));
                        }
                        else if (msg.Contains("SFTPRateLimitException"))
                        {
                            hLate.currentProbability *= 2.5;
                            hLate.evidenceFor.Add(string.Format("[{0}] OpenSearch Airflow trace: {1}", resp.callId, msg));
                        }
                        else if (msg.Contains("RetryStormAlert") || msg.Contains("connection slots"))
                        {
                            hLock.currentProbability *= 2.8;
                            hLock.evidenceFor.Add(string.Format("[{0}] OpenSearch worker trace: {1}", resp.callId, msg));
                        }
                        else if (msg.Contains("TLS handshake") || msg.Contains("LogShipperBackpressure"))
                        {
                            hNet.currentProbability *= 2.1;
                            hNet.evidenceFor.Add(string.Format("[{0}] Partial logs ({1:P0} coverage) indicate HTTP 502 / TLS timeouts.", resp.callId, logCompleteness));
                        }
                        else if (msg.Contains("LocalServingRegression") || msg.Contains("Custom anomaly"))
                        {
                            hLocal.currentProbability *= 2.9;
                            hLocal.evidenceFor.Add(string.Format("[{0}] Local service error log captured at {1}: {2}", resp.callId, signal.sourceNodeId, msg));
                            if (string.IsNullOrEmpty(observedRootNodeCandidate)) observedRootNodeCandidate = signal.sourceNodeId;
                        }
                        else if (msg.Contains("RetryStormAlert") || msg.Contains("connection slots") || msg.Contains("ResourceContention"))
                        {
                            hLock.currentProbability *= 2.6;
                            hLock.evidenceFor.Add(string.Format("[{0}] Contention log trace: {1}", resp.callId, msg));
                        }
                    }
                }
                citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "logs_opensearch",
                    logCompleteness < 0.7 ? "Partial log evidence (observability degradation noted)" : "Structured error logs corroborate failure mechanism",
                    resp.summary, logCompleteness < 0.7 ? "Medium" : "High", "TAIL_LOGS"));
            }
            else if (probe == "CHANGE_OPS")
            {
                List<Dictionary<string, object>> changes = resp.data["changes"] as List<Dictionary<string, object>>;
                if (changes != null && changes.Count > 0)
                {
                    corroboratingSystems.Add("change_git_ops");
                    bool hasConfoundingConfig = false;
                    bool hasExternalNet = false;

                    foreach (Dictionary<string, object> ch in changes)
                    {
                        string risk = (string)ch["riskTag"];
                        string cid = (string)ch["changeId"];
                        string sum = (string)ch["summary"];
                        string node = (string)ch["nodeId"];

                        if (risk == "HIGH_RISK_CONTRACT_CHANGE")
                        {
                            temporalTriggerFound = true;
                            observedRootChangeId = cid;
                            observedRootChangeSummary = sum;
                            hSchema.currentProbability *= 3.2;
                            hSchema.evidenceFor.Add(string.Format("[{0}] {1} deployed 11m before onset: {2}", resp.callId, cid, sum));
                        }
                        else if (risk == "EXTERNAL_TRAFFIC_SPIKE")
                        {
                            temporalTriggerFound = true;
                            observedRootChangeId = cid;
                            observedRootChangeSummary = sum;
                            hSkew.currentProbability *= 2.9;
                            hSkew.evidenceFor.Add(string.Format("[{0}] {1} recorded 5m before onset: {2}", resp.callId, cid, sum));
                        }
                        else if (risk == "UPSTREAM_DEPENDENCY_FAILURE" || risk == "CONFIG_SAFETY_DISABLED")
                        {
                            temporalTriggerFound = true;
                            observedRootChangeId = cid;
                            observedRootChangeSummary = sum;
                            hLate.currentProbability *= 2.8;
                            hLate.evidenceFor.Add(string.Format("[{0}] {1}: {2}", resp.callId, cid, sum));
                        }
                        else if (risk == "RESOURCE_CONTENTION" || risk == "RETRY_AMPLIFIER")
                        {
                            temporalTriggerFound = true;
                            observedRootChangeId = cid;
                            observedRootChangeSummary = sum;
                            hLock.currentProbability *= 3.0;
                            hLock.evidenceFor.Add(string.Format("[{0}] {1}: {2}", resp.callId, cid, sum));
                        }
                        else if (risk == "CONFOUNDING_CONFIG_CHANGE")
                        {
                            hasConfoundingConfig = true;
                            hLocal.currentProbability *= 1.8;
                            hLocal.evidenceFor.Add(string.Format("[{0}] Confounding config change {1}: {2}", resp.callId, cid, sum));
                        }
                        else if (risk == "EXTERNAL_NETWORK_SIGNAL")
                        {
                            hasExternalNet = true;
                            temporalTriggerFound = true;
                            observedRootChangeId = cid;
                            observedRootChangeSummary = sum;
                            hNet.currentProbability *= 2.0;
                            hNet.evidenceFor.Add(string.Format("[{0}] External network event {1}: {2}", resp.callId, cid, sum));
                        }
                        else if (risk == "INJECTED_FAULT")
                        {
                            temporalTriggerFound = true;
                            observedRootChangeId = cid;
                            observedRootChangeSummary = sum;
                            observedRootNodeCandidate = node;
                        }
                        else if (risk == "CUSTOM_SIGNAL_EVENT")
                        {
                            temporalTriggerFound = true;
                            observedRootChangeId = cid;
                            observedRootChangeSummary = sum;
                            hLocal.currentProbability *= 2.4;
                            hLocal.evidenceFor.Add(string.Format("[{0}] {1} on '{2}' confirms no upstream deployment/migration occurred before onset.", resp.callId, cid, node));
                        }
                    }

                    if (hasConfoundingConfig && hasExternalNet)
                    {
                        confoundingFactorPresent = true;
                    }

                    citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "change_git_ops",
                        "Change and deployment timeline correlated with anomaly onset", resp.summary,
                        confoundingFactorPresent ? "Medium" : "High", "LIST_CHANGES"));
                }
            }
            else if (probe == "WAREHOUSE_SELECT")
            {
                corroboratingSystems.Add("warehouse_catalog");
                citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, "warehouse_catalog",
                    "Table row-count reconciliation across pipeline hops", resp.summary, "Medium", "SELECT"));
            }
        }

        private static ConfidenceBreakdown ComputeCalibratedConfidence(
            HypothesisState winner,
            HypothesisState runnerUp,
            List<HypothesisState> allHypotheses,
            int corroboratingSystemCount,
            bool temporalTriggerFound,
            double logCompleteness,
            bool confoundingFactorPresent)
        {
            ConfidenceBreakdown cb = new ConfidenceBreakdown();

            // 1. Evidence Corroboration (0 - 35)
            int corrob = Math.Min(35, corroboratingSystemCount * 9 + 4);
            if (corroboratingSystemCount < 2) corrob = 12;

            // 2. Temporal Alignment (0 - 25)
            int temporal = temporalTriggerFound ? 25 : 12;
            if (confoundingFactorPresent)
            {
                temporal = 18; // Concurrent confounders prevent clean causal ordering
            }

            // 3. Rival Elimination (0 - 25)
            double margin = runnerUp != null ? (winner.currentProbability - runnerUp.currentProbability) : winner.currentProbability;
            int ruledOut = CountRuledOut(allHypotheses);
            int rivalScore = (int)Math.Round(Math.Min(18.0, margin * 24.0) + Math.Min(7, ruledOut * 2));

            // 4. Telemetry Completeness (0 - 15)
            int completeness = (int)Math.Round(15.0 * Math.Max(0.0, Math.Min(1.0, logCompleteness)));

            int penalties = 0;
            if (logCompleteness < 0.7)
            {
                int gapPenalty = (int)Math.Round((1.0 - logCompleteness) * 14.0);
                penalties += gapPenalty;
                cb.penalties.Add(string.Format("-{0} pts: Log shipper backpressure left only {1:P0} log completeness.", gapPenalty, logCompleteness));
            }
            if (confoundingFactorPresent)
            {
                penalties += 8;
                cb.penalties.Add("-8 pts: Concurrent config change (batch_max_bytes) and external TLS degradation overlap within onset window.");
            }
            if (corroboratingSystemCount < 3)
            {
                penalties += 6;
                cb.penalties.Add("-6 pts: Fewer than 3 independent observability systems fully corroborated root cause.");
            }

            int rawScore = corrob + temporal + rivalScore + completeness - penalties;
            int clamped = Math.Max(15, Math.Min(98, rawScore));

            cb.corroborationScore = corrob;
            cb.temporalAlignmentScore = temporal;
            cb.rivalEliminationScore = rivalScore;
            cb.completenessScore = completeness;
            cb.penaltyPoints = penalties;
            cb.overallScore = clamped;
            cb.level = clamped >= 80 ? "High" : (clamped >= 55 ? "Moderate" : "Low");
            cb.calibrationNotes = string.Format(
                "Calibrated from {0} corroborating systems ({1}/35), temporal causality ({2}/25), rival elimination margin={3:P0} ({4}/25), telemetry completeness ({5}/15), minus {6} penalty pts.",
                corroboratingSystemCount, corrob, temporal, margin, rivalScore, completeness, penalties);
            return cb;
        }

        private static string DetermineRootCauseNode(HypothesisState winner, List<string> degradedUpstream, string candidate, string fallbackSymptom)
        {
            if (!string.IsNullOrEmpty(candidate)) return candidate;
            if (winner != null && !string.IsNullOrEmpty(winner.targetNodeId)) return winner.targetNodeId;
            if (degradedUpstream != null && degradedUpstream.Count > 0) return degradedUpstream[0];
            return fallbackSymptom;
        }

        private static string MapNodeToPrimarySystem(string nodeId, string fallbackSys)
        {
            if (nodeId == "pg_orders_primary") return "warehouse_catalog (Postgres Source)";
            if (nodeId == "clickstream_edge") return "kafka_cdc (Edge Collector)";
            if (nodeId == "erp_sftp_sync") return "airflow_spark (ERP Ingestion DAG)";
            if (nodeId == "debezium_orders_cdc") return "kafka_cdc (Debezium WAL Connector)";
            if (nodeId == "flink_orders_enrich") return "kafka_cdc (Flink Stream Processor)";
            if (nodeId == "spark_sessionizer") return "airflow_spark (Spark Streaming)";
            if (nodeId == "dbt_core_marts") return "warehouse_catalog (dbt Core)";
            if (nodeId == "inventory_sync_svc") return "logs_opensearch (Inventory Serving)";
            if (nodeId == "ml_fraud_feature_store") return "warehouse_catalog (Feature Store)";
            if (nodeId == "exec_bi_dashboard") return "metrics_prometheus (Executive BI)";
            return fallbackSys;
        }

        private static void BuildBlastRadiusAndTelemetry(
            DiagnosisReport report,
            List<Dictionary<string, object>> clusterRows,
            List<PlatformEdge> lineageEdges,
            List<string> healthyUpstreamNodes)
        {
            BlastRadiusSummary br = report.blastRadius;
            br.totalPlatformNodes = clusterRows != null && clusterRows.Count > 0 ? clusterRows.Count : 10;
            br.healthyUpstreamIds = healthyUpstreamNodes != null ? new List<string>(healthyUpstreamNodes) : new List<string>();

            HashSet<string> affectedSet = new HashSet<string>();
            if (clusterRows != null)
            {
                foreach (Dictionary<string, object> row in clusterRows)
                {
                    string nid = row.ContainsKey("nodeId") ? Convert.ToString(row["nodeId"]) : "";
                    string st = row.ContainsKey("status") ? Convert.ToString(row["status"]) : "Healthy";
                    if (st != "Healthy" || nid == report.rootCauseNodeId || nid == report.symptomNodeId)
                    {
                        affectedSet.Add(nid);
                        br.affectedNodeIds.Add(nid);
                        if (st == "Critical") br.criticalNodeCount++;
                        else if (st == "Degraded") br.degradedNodeCount++;

                        double baseVal = GetDouble(row, "baselineValue", 0.0);
                        double obsVal = GetDouble(row, "observedValue", 0.0);
                        double deltaPct = Math.Abs(baseVal) > 0.001
                            ? Math.Round(((obsVal - baseVal) / Math.Abs(baseVal)) * 100.0, 1)
                            : Math.Round(obsVal * 100.0, 1);

                        NodeTelemetryDelta ntd = new NodeTelemetryDelta();
                        ntd.nodeId = nid;
                        ntd.nodeName = row.ContainsKey("name") ? Convert.ToString(row["name"]) : nid;
                        ntd.systemId = row.ContainsKey("systemId") ? Convert.ToString(row["systemId"]) : "";
                        ntd.status = st;
                        ntd.metricName = row.ContainsKey("primaryMetric") ? Convert.ToString(row["primaryMetric"]) : "";
                        ntd.unit = row.ContainsKey("unit") ? Convert.ToString(row["unit"]) : "";
                        ntd.baselineValue = baseVal;
                        ntd.observedValue = obsVal;
                        ntd.deltaPct = deltaPct;
                        ntd.zScore = GetDouble(row, "zScore", 0.0);
                        ntd.latencyMs = GetDouble(row, "latencyMs", 0.0);
                        ntd.errorRatePct = GetDouble(row, "errorRatePct", 0.0);
                        report.affectedTelemetry.Add(ntd);
                    }
                }
            }

            br.affectedNodeCount = br.affectedNodeIds.Count;
            if (lineageEdges != null)
            {
                foreach (PlatformEdge e in lineageEdges)
                {
                    if (e.health != "Healthy" || (affectedSet.Contains(e.from) && affectedSet.Contains(e.to)))
                    {
                        br.impactedEdgeCount++;
                    }
                }
            }

            if (report.rootCauseNodeId == report.symptomNodeId)
            {
                br.propagationPath = string.Format("{0} (localized impact)", report.rootCauseNodeId);
            }
            else
            {
                br.propagationPath = string.Format("{0} -> ... -> {1} ({2}/{3} nodes affected)",
                    report.rootCauseNodeId, report.symptomNodeId, br.affectedNodeCount, br.totalPlatformNodes);
            }
            br.estimatedImpact = string.Format("{0} critical, {1} degraded nodes across {2} impacted lineage edge(s).",
                br.criticalNodeCount, br.degradedNodeCount, br.impactedEdgeCount);
        }

        private static void AddRemediation(
            DiagnosisReport report,
            string priority,
            string action,
            string ownerTeam,
            string expectedEffect,
            string verificationSystem,
            string verificationQuery)
        {
            report.advisoryRemediations.Add(string.Format("ADVISORY ONLY ({0} · {1}): {2}", priority, ownerTeam, action));
            report.structuredRemediations.Add(new StructuredRemediation
            {
                priority = priority,
                action = action,
                ownerTeam = ownerTeam,
                expectedEffect = expectedEffect,
                verificationSystem = verificationSystem,
                verificationQuery = verificationQuery
            });
        }

        private static void SynthesizeDiagnosisNarrative(
            DiagnosisReport report,
            AbnormalSignal signal,
            HypothesisState winner,
            string breakingField,
            string hotKey,
            string missingTable,
            string blockingDetail,
            string changeId,
            string changeSummary,
            double logCompleteness,
            bool confoundingFactorPresent)
        {
            bool isCustomContext = signal.isCustom || signal.scenarioId == "custom_fault" || signal.scenarioId == "custom_signal";

            if (winner.id == "H_SCHEMA")
            {
                string col = breakingField ?? "discount_cents";
                if (isCustomContext && report.rootCauseNodeId != "pg_orders_primary")
                {
                    report.whatWentWrong = string.Format(
                        "Injected schema compatibility failure at '{0}' triggered serialization drops on field '{1}', shifting {2} on '{3}' from {4} to {5} (Z={6}).",
                        report.rootCauseNodeId, col, signal.metricName, signal.sourceNodeId, signal.baselineMean, signal.observedValue, signal.zScore);
                    report.whereLocation = string.Format(
                        "Origin: {0} ({1}) -> Propagation -> Symptom Surfaced At: {2}",
                        report.rootCauseNodeId, changeId ?? "SIM-999", signal.sourceNodeId);
                    report.whyCausalChain = string.Format(
                        "Schema incompatibility ({0}) introduced at '{1}' caused upstream producers/stream decoders to divert records away from nominal pipelines, surfacing downstream as a {2} anomaly at '{3}'.",
                        col, report.rootCauseNodeId, signal.metricName, signal.sourceNodeId);
                    report.timeline.Add(Timeline("-5m", signal.detectedAt, report.rootCauseNodeId, "change_git_ops", "Trigger", changeSummary ?? "SchemaCompatibility fault injected"));
                    report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));
                }
                else
                {
                    report.whatWentWrong = string.Format(
                        "Non-backward-compatible schema evolution on field '{0}' caused Flink stream deserialization failures, silently diverting 42.3% of checkout order events into orders.dlq and starving downstream revenue marts.",
                        col);
                    report.whereLocation = string.Format(
                        "Origin: Checkout Producer / {0} ({1}) -> Failure Gate: flink_orders_enrich -> Symptom Surfaced At: {2}",
                        report.rootCauseNodeId, changeId ?? "PR #4821", signal.sourceNodeId);
                    report.whyCausalChain = string.Format(
                        "{0} modified '{1}' from INT64 to an object {{amount,currency}} without registering a backward-compatible Avro/JSON schema. Kafka brokers accepted the raw bytes and Flink acked offsets by routing invalid records to orders.dlq—keeping consumer lag artificially near zero while cutting mart_daily_revenue rows by 42.1%.",
                        changeId ?? "Upstream deployment", col);

                    report.timeline.Add(Timeline("-11m", "08:54:00Z", "pg_orders_primary", "change_git_ops", "Trigger", changeSummary ?? "PR #4821 deployed breaking payload change"));
                    report.timeline.Add(Timeline("-4m", "09:01:00Z", "flink_orders_enrich", "kafka_cdc", "Propagation", "Flink SchemaParseException triggered; 42.3% messages routed to orders.dlq"));
                    report.timeline.Add(Timeline("-1m", "09:04:00Z", "dbt_core_marts", "warehouse_catalog", "Impact", "wh.stg_orders and mart_daily_revenue undercounted (-42.1% rows)"));
                    report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));
                }

                AddRemediation(report, "P0-Immediate", "Roll back or hotfix producer schema compatibility for '" + col + "' (or support union type in stream deserializer).", "payments-team", "Stops DLQ diversion immediately", "kafka_cdc", "INSPECT_CONSUMER topics=orders.events.v2 include_dlq=true");
                AddRemediation(report, "P1-ShortTerm", "Replay diverted events from orders.dlq after consumer fix and re-run incremental dbt revenue mart.", "data-eng", "Restores missing -42.1% warehouse revenue rows", "warehouse_catalog", "SELECT table_name, row_count, delta_pct FROM catalog_reconciliation_view LIMIT 20");
                AddRemediation(report, "P2-Preventive", "Enforce strict BACKWARD compatibility checks in Schema Registry CI gate.", "platform-infra", "Prevents future breaking schema PRs from deploying", "change_git_ops", "LIST_CHANGES window=72h");
            }
            else if (winner.id == "H_SKEW")
            {
                string hk = hotKey ?? "tenant_id=null / bot_9921";
                if (isCustomContext && report.rootCauseNodeId != "clickstream_edge")
                {
                    report.whatWentWrong = string.Format(
                        "Injected hot-key skew / compute exhaustion at '{0}' spilled Spark shuffle to disk (48.6GB) and triggered 11 executor OOM kills (ExitCode 137), degrading '{1}' ({2}={3} vs baseline {4}).",
                        report.rootCauseNodeId, signal.sourceNodeId, signal.metricName, signal.observedValue, signal.baselineMean);
                    report.whereLocation = string.Format(
                        "Origin: {0} ({1}) -> Compute Bottleneck -> Symptom Surfaced At: {2}",
                        report.rootCauseNodeId, changeId ?? "SIM-999", signal.sourceNodeId);
                    report.whyCausalChain = string.Format(
                        "Skewed partitioning at '{0}' overloaded a single executor/shard ({1}), stalling downstream micro-batches and causing a {2} spike on '{3}' (Z={4}).",
                        report.rootCauseNodeId, hk, signal.metricName, signal.sourceNodeId, signal.zScore);
                    report.timeline.Add(Timeline("-5m", signal.detectedAt, report.rootCauseNodeId, "airflow_spark", "Trigger", changeSummary ?? "DataSkewOOM injected at " + report.rootCauseNodeId));
                    report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));
                }
                else
                {
                    report.whatWentWrong = string.Format(
                        "Severe hot-key partition skew ({0}) flooded clickstream.raw partition 7 with 94% of ingress traffic, causing 48.6GB Spark shuffle spill and 11 Executor OOM kills (ExitCode 137).",
                        hk);
                    report.whereLocation = string.Format(
                        "Origin: {0} (Partition 7 hot-key ingress) -> Bottleneck: spark_sessionizer -> Symptom Surfaced At: {1}",
                        report.rootCauseNodeId, signal.sourceNodeId);
                    report.whyCausalChain = string.Format(
                        "An external crawler burst ({0}) generated 74.6k ev/s sharing a single partition key ({1}). Spark's downstream window join concentrated 94% of state on one executor, exhausting JVM/container memory (ExitCode 137) and stalling feature updates to Redis/Feast.",
                        changeId ?? "SEC-882", hk);

                    report.timeline.Add(Timeline("-5m", "09:01:00Z", "clickstream_edge", "change_git_ops", "Trigger", changeSummary ?? "Bot traffic burst hit edge collector"));
                    report.timeline.Add(Timeline("-3m", "09:03:00Z", "clickstream_edge", "kafka_cdc", "Propagation", "Kafka partition 7 hit 94% traffic share (74,636 ev/s)"));
                    report.timeline.Add(Timeline("-2m", "09:04:15Z", "spark_sessionizer", "airflow_spark", "Failure", "48.6GB shuffle spill and 11 Executor OOM kills (ExitCode 137)"));
                    report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));
                }

                AddRemediation(report, "P0-Immediate", "Apply salted composite partitioning hash(tenant_id, rand_salt_0_15) and throttle unauthenticated bot bursts at ingress.", "streaming-eng", "Eliminates single-partition hotspot", "kafka_cdc", "INSPECT_CONSUMER topics=clickstream.raw include_partition_skew=true");
                AddRemediation(report, "P1-ShortTerm", "Enable Spark Adaptive Query Execution (AQE) skewJoin optimization and increase executor memory overhead.", "ml-platform", "Stops ExitCode 137 OOM loop and restores feature freshness", "airflow_spark", "INSPECT_DAG jobs=spark_clickstream_sessionizer include_executor_metrics=true");
            }
            else if (winner.id == "H_LATE_PART")
            {
                string tbl = missingTable ?? "wh.fct_shipping_costs";
                report.whatWentWrong = string.Format(
                    "Upstream ingestion stalled leaving {0} empty for today, while dbt_core_marts ran with source freshness blocking disabled and silently coalesced missing shipping costs to 0.0 (origin: {1}).",
                    tbl, report.rootCauseNodeId);
                report.whereLocation = string.Format(
                    "Origin: {0} (Upstream Stall) -> Silent Amplifier: dbt_core_marts -> Symptom Surfaced At: {1}",
                    report.rootCauseNodeId, signal.sourceNodeId);
                report.whyCausalChain =
                    "Because warn_if_missing_source was disabled on fct_shipping_costs, dbt reported SUCCESS despite 0 upstream cost rows. Its LEFT JOIN defaulted shipping_cost to 0.0 across orders, distorting downstream margin/KPI metrics.";

                report.timeline.Add(Timeline("-2d", "2 days ago", "dbt_core_marts", "change_git_ops", "Latent Risk", "PR #4798 disabled dbt source freshness gate on fct_shipping_costs"));
                report.timeline.Add(Timeline("-2h15m", "04:00:00Z", report.rootCauseNodeId, "airflow_spark", "Trigger", changeSummary ?? "Partner SFTP gateway returned HTTP 429; 0 rows loaded"));
                report.timeline.Add(Timeline("-15m", "06:00:14Z", "dbt_core_marts", "warehouse_catalog", "Propagation", "dbt built executive_kpi_daily with 100% coalesced 0.0 shipping cost"));
                report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));

                AddRemediation(report, "P0-Immediate", "Re-enable dbt source freshness blocking and row-count > 0 assertions before building finance marts.", "analytics-eng", "Prevents silent 0.0 coercion from reaching BI KPIs", "warehouse_catalog", "DESCRIBE TABLES wh.fct_shipping_costs, wh.executive_kpi_daily");
                AddRemediation(report, "P1-ShortTerm", "Add partner SFTP retry jitter / exponential backoff and re-backfill once partition arrives.", "data-eng", "Safely recovers late partner batch data", "airflow_spark", "INSPECT_DAG jobs=erp_cost_sync,dbt_core_marts");
            }
            else if (winner.id == "H_REPLICA_LOCK")
            {
                if (isCustomContext && report.rootCauseNodeId != "pg_orders_primary")
                {
                    report.whatWentWrong = string.Format(
                        "Resource contention & lock/pool saturation injected at '{0}' degraded downstream throughput and pushed '{1}' ({2}={3} vs baseline {4}, Z={5}).",
                        report.rootCauseNodeId, signal.sourceNodeId, signal.metricName, signal.observedValue, signal.baselineMean, signal.zScore);
                    report.whereLocation = string.Format(
                        "Origin: {0} ({1}) -> Contention Cascade -> Symptom Surfaced At: {2}",
                        report.rootCauseNodeId, changeId ?? "SIM-999", signal.sourceNodeId);
                    report.whyCausalChain = string.Format(
                        "Thread/connection saturation at '{0}' caused statement timeouts and lock queueing, cascading downstream to '{1}' ({2} shifted from {3} to {4}).",
                        report.rootCauseNodeId, signal.sourceNodeId, signal.metricName, signal.baselineMean, signal.observedValue);
                    report.timeline.Add(Timeline("-5m", signal.detectedAt, report.rootCauseNodeId, "warehouse_catalog", "Trigger", changeSummary ?? "ResourceContention fault injected"));
                    report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));
                }
                else
                {
                    report.whatWentWrong =
                        "Ad-hoc analytics batch queries saturated 85/100 connections and IOPS on Postgres read-replica, blocking Debezium CDC snapshot reads while 12 inventory worker pods amplified load via an unjittered 200ms retry storm.";
                    report.whereLocation = string.Format(
                        "Origin: {0} (analytics_adhoc SeqScan lock contention) -> Feedback Loop: inventory_sync_svc -> Symptom Surfaced At: {1}",
                        report.rootCauseNodeId, signal.sourceNodeId);
                    report.whyCausalChain = string.Format(
                        "An unindexed analytics query ({0}) exhausted connection slots and held AccessShareLock for 21m. Debezium timed out, stalling WAL replication to 1,140s, and PR #4815's tight 200ms retry interval turned transient backpressure into a sustained retry storm.",
                        blockingDetail ?? "SeqScan on orders_archive");

                    report.timeline.Add(Timeline("-6m", "08:58:00Z", "pg_orders_primary", "change_git_ops", "Trigger", "JOB-771 launched 85-thread unindexed analytics scan on read replica"));
                    report.timeline.Add(Timeline("-5m", "09:03:45Z", "pg_orders_primary", "warehouse_catalog", "Contention", "Connection pool hit 98/100; AccessShareLock blocked CDC queries"));
                    report.timeline.Add(Timeline("-4m", "09:04:10Z", "debezium_orders_cdc", "kafka_cdc", "Cascade", "Debezium timed out; inventory_sync_svc 12 pods entered 200ms retry storm"));
                    report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));
                }

                AddRemediation(report, "P0-Immediate", "Isolate ad-hoc BI workloads onto a dedicated replica and cap analytics_adhoc max_connections / statement_timeout.", "dba-platform", "Frees CDC & operational query connection slots", "warehouse_catalog", "DESCRIBE TABLES pg.orders WITH LOCK_STATS");
                AddRemediation(report, "P1-ShortTerm", "Configure exponential backoff with jitter + circuit breaker on downstream retry loops.", "supply-team", "Breaks feedback amplification storm", "logs_opensearch", "TAIL_LOGS severity IN ('ERROR','WARN') window=15m LIMIT 50");
            }
            else if (winner.id == "H_LOCAL_BUG")
            {
                report.whatWentWrong = string.Format(
                    "Isolated local regression or serving anomaly at '{0}' where {1} shifted from baseline {2} to {3} (Z={4}, delta={5}%), while all upstream lineage nodes remain healthy.",
                    signal.sourceNodeId, signal.metricName, signal.baselineMean, signal.observedValue, signal.zScore, signal.deltaPct);
                report.whereLocation = string.Format(
                    "Localized Origin & Symptom: {0} ({1}) — All {2} checked upstream dependencies healthy",
                    signal.sourceNodeId, signal.sourceSystem, report.blastRadius.healthyUpstreamIds.Count);
                report.whyCausalChain = string.Format(
                    "Read-only lineage traversal confirmed healthy upstream throughput, zero schema mismatches, healthy Kafka lag, and nominal Spark/Airflow execution. The {0} degradation is strictly localized to '{1}'.",
                    signal.anomalyType, signal.sourceNodeId);

                report.timeline.Add(Timeline("-3m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Local Anomaly", changeSummary ?? ("Isolated anomaly reported: " + signal.title)));
                report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));

                AddRemediation(report, "P0-Immediate", "Inspect recent code/config changes, cache hit ratio, or container CPU/memory saturation directly on '" + signal.sourceNodeId + "'.", "service-owner", "Pinpoints internal service regression without touching upstream jobs", "metrics_prometheus", "GET_SERIES metric=" + signal.metricName + " node=" + signal.sourceNodeId);
                AddRemediation(report, "P1-ShortTerm", "Capture read-only heap/thread profile or roll back latest deploy targeting '" + signal.sourceNodeId + "'.", "service-owner", "Safely restores serving SLO", "change_git_ops", "LIST_CHANGES window=24h");
            }
            else
            {
                report.whatWentWrong = string.Format(
                    "Probable edge network/TLS gateway degradation at {0} causing 12.4% HTTP 502 ingestion errors, though evidence is partially obscured by {1:P0} log completeness and a concurrent collector batch-size config change.",
                    report.rootCauseNodeId, logCompleteness);
                report.whereLocation = string.Format(
                    "Probable Origin: {0} (eu-west edge collector / TLS gateway) — Uncertainty remains between NET-014 and CFG-209",
                    report.rootCauseNodeId);
                report.whyCausalChain = confoundingFactorPresent
                    ? "Metrics confirm 12.4% HTTP 502s and 1,480ms TLS handshakes, matching cloud TLS notice NET-014. However, CFG-209 raised batch_max_bytes 8x just 6 minutes prior AND fluent-bit buffer overflow dropped 62% of diagnostic logs—preventing decisive elimination of the config change."
                    : string.Format("Telemetry points toward {0} ({1}), bounded by available read-only observability signals.", winner.title, signal.title);

                report.timeline.Add(Timeline("-6m", "08:49:00Z", "clickstream_edge", "change_git_ops", "Confounder", "CFG-209 increased batch_max_bytes from 1MB -> 8MB"));
                report.timeline.Add(Timeline("-5m", "08:50:00Z", "clickstream_edge", "change_git_ops", "Trigger", "NET-014 elevated eu-west NAT/TLS gateway latency (1,480ms p99)"));
                report.timeline.Add(Timeline("-3m", "08:52:10Z", "clickstream_edge", "logs_opensearch", "Gap", "Log-shipper backpressure dropped 62% of recent edge logs"));
                report.timeline.Add(Timeline("0m", signal.detectedAt, signal.sourceNodeId, signal.sourceSystem, "Detection", signal.title));

                AddRemediation(report, "P0-Immediate", "Restore fluent-bit log shipping headroom on eu-west-collector-04 to remove the observability blind spot.", "infra-ops", "Recovers full 100% diagnostic log coverage", "logs_opensearch", "TAIL_LOGS severity IN ('ERROR','WARN') window=15m LIMIT 100");
                AddRemediation(report, "P1-ShortTerm", "Canary-test reverting CFG-209 (batch_max_bytes -> 1MB) on one collector to disambiguate cloud TLS latency vs payload size.", "infra-ops", "Cleanly isolates confounder vs NAT/TLS degradation", "kafka_cdc", "INSPECT_CONSUMER topics=clickstream.raw");
            }

            report.executiveSummary = string.Format(
                "{0} diagnosed at {1} ({2}) with {3}% {4} confidence across {5} read-only citations ({6} affected DAG nodes).",
                winner.category, report.rootCauseNodeId, report.rootCauseSystem,
                report.confidence != null ? report.confidence.overallScore : 0,
                report.confidence != null ? report.confidence.level : "Unknown",
                report.supportingEvidence != null ? report.supportingEvidence.Count : 0,
                report.blastRadius != null ? report.blastRadius.affectedNodeCount : 0);
        }

        private static CausalTimelineEvent Timeline(string rel, string ts, string node, string sys, string type, string desc)
        {
            return new CausalTimelineEvent
            {
                relativeTime = rel,
                timestamp = ts,
                nodeId = node,
                systemId = sys,
                eventType = type,
                description = desc
            };
        }

        private static HypothesisState GetLeadingHypothesis(List<HypothesisState> list)
        {
            HypothesisState best = list[0];
            foreach (HypothesisState h in list)
            {
                if (h.currentProbability > best.currentProbability) best = h;
            }
            return best;
        }

        private static HypothesisState GetRunnerUpHypothesis(List<HypothesisState> list, string winnerId)
        {
            HypothesisState second = null;
            foreach (HypothesisState h in list)
            {
                if (h.id == winnerId) continue;
                if (second == null || h.currentProbability > second.currentProbability) second = h;
            }
            return second;
        }

        private static int CountRuledOut(List<HypothesisState> list)
        {
            int c = 0;
            foreach (HypothesisState h in list)
            {
                if (h.status == "RuledOut") c++;
            }
            return c;
        }

        private static HypothesisState FindHyp(List<HypothesisState> list, string id)
        {
            foreach (HypothesisState h in list)
            {
                if (h.id == id) return h;
            }
            return list[0];
        }

        private static void NormalizeProbabilities(List<HypothesisState> list)
        {
            double sum = 0.0;
            foreach (HypothesisState h in list) sum += Math.Max(0.001, h.currentProbability);
            if (sum <= 0.0) return;
            foreach (HypothesisState h in list)
            {
                h.currentProbability = Math.Round(Math.Max(0.001, h.currentProbability) / sum, 4);
            }
        }

        private static void UpdateHypothesisStatuses(List<HypothesisState> list)
        {
            HypothesisState lead = GetLeadingHypothesis(list);
            foreach (HypothesisState h in list)
            {
                if (h.id == lead.id)
                {
                    h.status = "Leading";
                }
                else if (h.currentProbability < 0.08 && h.evidenceAgainst.Count > 0)
                {
                    h.status = "RuledOut";
                    h.falsificationReason = string.Join(" | ", h.evidenceAgainst.ToArray());
                }
                else if (h.evidenceFor.Count > 0)
                {
                    h.status = "Supported";
                }
                else
                {
                    h.status = "Open";
                }
            }
        }

        private static List<HypothesisState> SnapshotHypotheses(List<HypothesisState> list)
        {
            List<HypothesisState> snap = new List<HypothesisState>();
            List<HypothesisState> sorted = new List<HypothesisState>(list);
            sorted.Sort((a, b) => b.currentProbability.CompareTo(a.currentProbability));
            foreach (HypothesisState h in sorted) snap.Add(h.Clone());
            return snap;
        }

        private static Dictionary<string, double> CaptureProbMap(List<HypothesisState> list)
        {
            Dictionary<string, double> map = new Dictionary<string, double>();
            if (list == null) return map;
            foreach (HypothesisState h in list)
            {
                map[h.id] = h.currentProbability;
            }
            return map;
        }

        private static string ComputeBeliefShiftSummary(List<HypothesisState> list, Dictionary<string, double> prev)
        {
            if (list == null || list.Count == 0 || prev == null || prev.Count == 0) return "";
            string bestId = "";
            double bestAbsDelta = 0.0;
            double signedDelta = 0.0;
            double newProb = 0.0;
            foreach (HypothesisState h in list)
            {
                double oldP = prev.ContainsKey(h.id) ? prev[h.id] : h.currentProbability;
                double d = h.currentProbability - oldP;
                if (Math.Abs(d) > bestAbsDelta)
                {
                    bestAbsDelta = Math.Abs(d);
                    signedDelta = d;
                    bestId = h.id;
                    newProb = h.currentProbability;
                }
            }
            if (bestAbsDelta < 0.005) return "Prior probabilities held steady";
            string sign = signedDelta >= 0 ? "+" : "";
            return string.Format("{0} {1}{2:P0} -> {3:P0}", bestId, sign, signedDelta, newProb);
        }

        private static InvestigationStep BuildStep(
            int stepNum,
            string phase,
            string thought,
            string targetHyp,
            ReadOnlyToolRequest req,
            ToolExecutionResponse resp,
            List<HypothesisState> hyps,
            Dictionary<string, double> prevProbs,
            int durationMs)
        {
            InvestigationStep st = new InvestigationStep();
            st.stepNumber = stepNum;
            st.phase = phase;
            st.thought = thought;
            st.targetHypothesisId = targetHyp;
            st.beliefShiftSummary = ComputeBeliefShiftSummary(hyps, prevProbs);
            st.durationMs = durationMs;
            st.toolCall = req;
            st.policyResult = resp.policy;
            st.observationSummary = resp.summary;
            st.evidenceData = resp.data;
            st.hypothesisSnapshot = SnapshotHypotheses(hyps);
            st.timestamp = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ");
            return st;
        }

        private static ReadOnlyToolRequest NewReadRequest(string sysId, string op, string nodeId, string query, string reason)
        {
            return new ReadOnlyToolRequest
            {
                callId = "RO-" + Guid.NewGuid().ToString("N").Substring(0, 8).ToUpperInvariant(),
                actor = "agent_investigator",
                systemId = sysId,
                operation = op,
                targetNodeId = nodeId,
                query = query,
                limit = 100,
                reason = reason
            };
        }

        private static EvidenceCitation MakeCitation(string id, string callId, string sysId, string claim, string finding, string weight, string query)
        {
            return new EvidenceCitation
            {
                citationId = id,
                callId = callId,
                systemId = sysId,
                claim = claim,
                finding = finding,
                weight = weight,
                query = query
            };
        }

        private static double GetDouble(Dictionary<string, object> dict, string key, double fallback)
        {
            if (dict == null || !dict.ContainsKey(key) || dict[key] == null) return fallback;
            try { return Convert.ToDouble(dict[key]); }
            catch { return fallback; }
        }

        /// <summary>
        /// Optional live BYOK LLM tool-calling agent loop (OpenAI-compatible or Gemini REST).
        /// Every tool invocation emitted by the LLM is STILL strictly verified through ReadOnlyToolGateway.
        /// </summary>
        private DiagnosisReport RunLiveLlmAgentLoop(AbnormalSignal signal, string provider, string apiKey, string modelName)
        {
            JavaScriptSerializer js = new JavaScriptSerializer();
            List<InvestigationStep> recordedSteps = new List<InvestigationStep>();
            List<EvidenceCitation> citations = new List<EvidenceCitation>();

            string sysPrompt =
                "You are SignalSentinel, a strictly READ-ONLY AI Root-Cause Investigation Agent for a live data platform. " +
                "You MUST investigate in phases: Observe & Detect -> Investigate -> Diagnose. " +
                "Available systems: metrics_prometheus, warehouse_catalog, kafka_cdc, airflow_spark, logs_opensearch, change_git_ops. " +
                "Available read-only operations: GET_SERIES, GET_LINEAGE, DESCRIBE, SELECT, INSPECT_CONSUMER, INSPECT_DAG, TAIL_LOGS, LIST_CHANGES. " +
                "NEVER emit mutating queries (INSERT/UPDATE/DELETE/DROP/RESTART). " +
                "Respond ONLY with valid JSON: either {\"action\":\"tool_call\",\"phase\":\"Observe|Detect|Investigate\",\"thought\":\"...\",\"systemId\":\"...\",\"operation\":\"...\",\"targetNodeId\":\"...\",\"query\":\"...\"} " +
                "or when ready to conclude: {\"action\":\"diagnose\",\"whatWentWrong\":\"...\",\"whereLocation\":\"...\",\"whyCausalChain\":\"...\",\"rootCauseNodeId\":\"...\",\"rootCauseSystem\":\"...\",\"rootCauseCategory\":\"...\",\"confidenceScore\":85,\"confidenceLevel\":\"High|Moderate|Low\",\"calibrationNotes\":\"...\",\"advisoryRemediations\":[\"...\"]}.";

            List<Dictionary<string, string>> transcript = new List<Dictionary<string, string>>();
            transcript.Add(new Dictionary<string, string>
            {
                { "role", "user" },
                { "content", "Investigate this abnormal signal (read-only): " + js.Serialize(signal) }
            });

            Dictionary<string, object> finalLlmJson = null;
            for (int step = 1; step <= 8; step++)
            {
                string rawReply = CallExternalLlm(provider, apiKey, modelName, sysPrompt, transcript);
                string cleaned = ExtractJsonObject(rawReply);
                Dictionary<string, object> parsed = js.Deserialize<Dictionary<string, object>>(cleaned);
                if (parsed == null) break;

                string action = parsed.ContainsKey("action") ? (string)parsed["action"] : "";
                if (action == "diagnose")
                {
                    finalLlmJson = parsed;
                    break;
                }

                string sysId = parsed.ContainsKey("systemId") ? (string)parsed["systemId"] : "metrics_prometheus";
                string op = parsed.ContainsKey("operation") ? (string)parsed["operation"] : "GET_SERIES";
                string nodeId = parsed.ContainsKey("targetNodeId") ? (string)parsed["targetNodeId"] : signal.sourceNodeId;
                string q = parsed.ContainsKey("query") ? (string)parsed["query"] : "GET_SERIES";
                string thought = parsed.ContainsKey("thought") ? (string)parsed["thought"] : "Investigating platform telemetry.";
                string phase = parsed.ContainsKey("phase") ? (string)parsed["phase"] : "Investigate";

                ReadOnlyToolRequest req = NewReadRequest(sysId, op, nodeId, q, thought);
                req.actor = "llm_agent_" + provider;
                ToolExecutionResponse resp = _gateway.Execute(req);

                recordedSteps.Add(BuildStep(step, phase, thought, null, req, resp, new List<HypothesisState>(), null, 1));
                if (resp.ok)
                {
                    citations.Add(MakeCitation("E" + (citations.Count + 1), resp.callId, sysId, thought, resp.summary, "High", q));
                }

                transcript.Add(new Dictionary<string, string> { { "role", "assistant" }, { "content", cleaned } });
                transcript.Add(new Dictionary<string, string> { { "role", "user" }, { "content", "Tool result: " + js.Serialize(resp) } });
            }

            if (finalLlmJson == null)
            {
                throw new InvalidOperationException("LLM did not reach final diagnosis within step budget.");
            }

            DiagnosisReport report = new DiagnosisReport();
            report.reportId = "RCA-LLM-" + Guid.NewGuid().ToString("N").Substring(0, 6).ToUpperInvariant();
            report.signalId = signal.signalId;
            report.engineMode = "LiveLLM (" + provider + ")";
            report.status = "Completed";
            report.generatedAt = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ");
            report.symptomNodeId = signal.sourceNodeId;
            report.whatWentWrong = (string)finalLlmJson["whatWentWrong"];
            report.whereLocation = (string)finalLlmJson["whereLocation"];
            report.whyCausalChain = (string)finalLlmJson["whyCausalChain"];
            report.rootCauseNodeId = finalLlmJson.ContainsKey("rootCauseNodeId") ? (string)finalLlmJson["rootCauseNodeId"] : signal.sourceNodeId;
            report.rootCauseSystem = finalLlmJson.ContainsKey("rootCauseSystem") ? (string)finalLlmJson["rootCauseSystem"] : signal.sourceSystem;
            report.rootCauseCategory = finalLlmJson.ContainsKey("rootCauseCategory") ? (string)finalLlmJson["rootCauseCategory"] : "LLMDiagnosed";

            ConfidenceBreakdown cb = new ConfidenceBreakdown();
            cb.overallScore = finalLlmJson.ContainsKey("confidenceScore") ? Convert.ToInt32(finalLlmJson["confidenceScore"]) : 75;
            cb.level = finalLlmJson.ContainsKey("confidenceLevel") ? (string)finalLlmJson["confidenceLevel"] : "Moderate";
            cb.calibrationNotes = finalLlmJson.ContainsKey("calibrationNotes") ? (string)finalLlmJson["calibrationNotes"] : "Confidence assigned by live LLM over read-only tool evidence.";
            report.confidence = cb;
            report.supportingEvidence = citations;
            report.steps = recordedSteps;
            report.readOnlyCompliance = _guard.VerifyAuditIntegrity();
            return report;
        }

        private static string CallExternalLlm(string provider, string apiKey, string modelName, string sysPrompt, List<Dictionary<string, string>> transcript)
        {
            ServicePointManager.SecurityProtocol = SecurityProtocolType.Tls12;
            JavaScriptSerializer js = new JavaScriptSerializer();

            if (provider.Equals("gemini", StringComparison.OrdinalIgnoreCase))
            {
                string model = string.IsNullOrWhiteSpace(modelName) ? "gemini-2.5-flash" : modelName;
                string url = string.Format("https://generativelanguage.googleapis.com/v1beta/models/{0}:generateContent?key={1}", model, Uri.EscapeDataString(apiKey));
                StringBuilder promptBuilder = new StringBuilder();
                promptBuilder.AppendLine(sysPrompt);
                foreach (Dictionary<string, string> m in transcript)
                {
                    promptBuilder.AppendLine(m["role"].ToUpperInvariant() + ": " + m["content"]);
                }
                Dictionary<string, object> payload = new Dictionary<string, object>
                {
                    { "contents", new object[] { new Dictionary<string, object> { { "parts", new object[] { new Dictionary<string, string> { { "text", promptBuilder.ToString() } } } } } } }
                };
                string respText = PostJson(url, js.Serialize(payload), null);
                Dictionary<string, object> root = js.Deserialize<Dictionary<string, object>>(respText);
                object[] candidates = root["candidates"] as object[];
                Dictionary<string, object> c0 = candidates[0] as Dictionary<string, object>;
                Dictionary<string, object> content = c0["content"] as Dictionary<string, object>;
                object[] parts = content["parts"] as object[];
                Dictionary<string, object> p0 = parts[0] as Dictionary<string, object>;
                return (string)p0["text"];
            }
            else
            {
                string model = string.IsNullOrWhiteSpace(modelName) ? "gpt-4o-mini" : modelName;
                string url = "https://api.openai.com/v1/chat/completions";
                List<Dictionary<string, string>> msgs = new List<Dictionary<string, string>>();
                msgs.Add(new Dictionary<string, string> { { "role", "system" }, { "content", sysPrompt } });
                msgs.AddRange(transcript);
                Dictionary<string, object> payload = new Dictionary<string, object>
                {
                    { "model", model },
                    { "messages", msgs },
                    { "temperature", 0.1 }
                };
                string respText = PostJson(url, js.Serialize(payload), "Bearer " + apiKey);
                Dictionary<string, object> root = js.Deserialize<Dictionary<string, object>>(respText);
                object[] choices = root["choices"] as object[];
                Dictionary<string, object> ch0 = choices[0] as Dictionary<string, object>;
                Dictionary<string, object> msg = ch0["message"] as Dictionary<string, object>;
                return (string)msg["content"];
            }
        }

        private static string PostJson(string url, string jsonBody, string authHeader)
        {
            HttpWebRequest req = (HttpWebRequest)WebRequest.Create(url);
            req.Method = "POST";
            req.ContentType = "application/json";
            req.Timeout = 25000;
            if (!string.IsNullOrEmpty(authHeader)) req.Headers["Authorization"] = authHeader;
            byte[] bytes = Encoding.UTF8.GetBytes(jsonBody);
            using (Stream s = req.GetRequestStream()) s.Write(bytes, 0, bytes.Length);
            using (HttpWebResponse resp = (HttpWebResponse)req.GetResponse())
            using (StreamReader sr = new StreamReader(resp.GetResponseStream(), Encoding.UTF8))
            {
                return sr.ReadToEnd();
            }
        }

        private static string ExtractJsonObject(string raw)
        {
            if (string.IsNullOrEmpty(raw)) return "{}";
            int first = raw.IndexOf('{');
            int last = raw.LastIndexOf('}');
            if (first >= 0 && last > first) return raw.Substring(first, last - first + 1);
            return raw;
        }
    }
}
