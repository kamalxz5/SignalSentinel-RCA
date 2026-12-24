using System;
using System.Collections.Generic;
using System.Diagnostics;

namespace SignalSentinel
{
    /// <summary>
    /// Simulates a 10-node live data platform digital twin with streaming telemetry, DAG propagation,
    /// forensic stores across 6 observability/data systems, and custom fault injection.
    /// </summary>
    public class LivePlatformTwin
    {
        private readonly object _lock = new object();
        private readonly Random _rng = new Random(42);
        private readonly Dictionary<string, PlatformNode> _nodes = new Dictionary<string, PlatformNode>();
        private readonly List<PlatformEdge> _edges = new List<PlatformEdge>();
        private readonly List<ScenarioDefinition> _scenarios = new List<ScenarioDefinition>();
        private readonly List<AbnormalSignal> _activeSignals = new List<AbnormalSignal>();

        private string _activeScenarioId = "scn_schema_drift";
        private string _customFaultType = null;
        private string _customTargetNodeId = null;
        private double _customSeverityScale = 1.0;
        private string _customNote = null;
        private AbnormalSignal _customSignal = null;
        private int _tickCount = 0;
        private bool _simulationRunning = true;
        private DateTime _incidentOnsetUtc = DateTime.UtcNow.AddMinutes(-9);

        public LivePlatformTwin()
        {
            InitializeScenarios();
            InitializeTopology();
            ActivateScenario("scn_schema_drift");
        }

        private void InitializeScenarios()
        {
            _scenarios.Add(new ScenarioDefinition
            {
                id = "scn_schema_drift",
                name = "Silent Schema Drift & DLQ Surge",
                shortLabel = "Schema Drift",
                category = "SchemaCompatibility",
                description = "PR #4821 changed orders.discount_cents from int64 to nested JSON object without Schema Registry compatibility check; Flink routes 42% of events to DLQ while Kafka lag stays ~0.",
                expectedDifficulty = "Medium-Hard (Deceptive low Kafka lag)",
                symptomNodeId = "exec_bi_dashboard",
                rootCauseNodeId = "pg_orders_primary"
            });

            _scenarios.Add(new ScenarioDefinition
            {
                id = "scn_hotkey_skew",
                name = "Hot-Key Data Skew & Spark OOM Cascade",
                shortLabel = "Hot-Key Skew",
                category = "DataSkewOOM",
                description = "Bot traffic surge on tenant_id=null / bot_9921 flooded partition 7 (94% of traffic), causing 48GB Spark shuffle spill, Executor ExitCode 137 OOM, and 4,200ms ML feature staleness.",
                expectedDifficulty = "Medium (Multi-hop compute bottleneck)",
                symptomNodeId = "ml_fraud_feature_store",
                rootCauseNodeId = "clickstream_edge"
            });

            _scenarios.Add(new ScenarioDefinition
            {
                id = "scn_late_partition",
                name = "Late Upstream Partition & Silent Left-Join Zeroing",
                shortLabel = "Late Partition",
                category = "LateArrivingData",
                description = "ERP SFTP HTTP 429 delayed erp_sftp_sync by 3h; dbt_core_marts ran on schedule and left-joined empty fct_shipping_costs partition as 0.0, warping executive gross_margin_pct by +18.4 pts.",
                expectedDifficulty = "Hard (Pipeline succeeded green with corrupted KPI)",
                symptomNodeId = "exec_bi_dashboard",
                rootCauseNodeId = "erp_sftp_sync"
            });

            _scenarios.Add(new ScenarioDefinition
            {
                id = "scn_replica_lock",
                name = "Analytics Lock Contention & CDC Retry Storm",
                shortLabel = "Pool Saturation",
                category = "ResourceContention",
                description = "Unindexed ad-hoc analytics scan consumed 85/100 replica pool connections and held AccessShareLock; Debezium timed out and 12 inventory pods triggered an aggressive retry storm.",
                expectedDifficulty = "Medium (Lock contention + feedback loop)",
                symptomNodeId = "inventory_sync_svc",
                rootCauseNodeId = "pg_orders_primary"
            });

            _scenarios.Add(new ScenarioDefinition
            {
                id = "scn_partial_evidence",
                name = "Ambiguous Edge Drop (Partial Log Outage)",
                shortLabel = "Partial Evidence",
                category = "NetworkTlsDegradation",
                description = "Edge eu-west dropped 12% requests with 502s, but log-shipper backpressure dropped 62% of logs while both TLS handshake latency and a batch_max_bytes config change occurred. Tests honest ~65% confidence calibration.",
                expectedDifficulty = "Calibration Test (Incomplete observability)",
                symptomNodeId = "clickstream_edge",
                rootCauseNodeId = "clickstream_edge"
            });

            _scenarios.Add(new ScenarioDefinition
            {
                id = "healthy",
                name = "Healthy Steady-State Baseline",
                shortLabel = "Healthy",
                category = "Healthy",
                description = "All 10 platform nodes operating within normal SLO envelopes. Use to verify zero false alarms or inject custom faults.",
                expectedDifficulty = "Baseline",
                symptomNodeId = "",
                rootCauseNodeId = ""
            });
        }

        private void InitializeTopology()
        {
            _nodes.Clear();
            _edges.Clear();

            AddNode("pg_orders_primary", "Postgres Orders & Replica", "warehouse_catalog", "Source", "OLTP Checkout DB + Read Replica", "qps", "req/s", 1420, 12);
            AddNode("clickstream_edge", "Clickstream Edge Collector", "kafka_cdc", "Ingestion", "Edge HTTP -> Kafka clickstream.raw (12p)", "ingress_eps", "ev/s", 48500, 18);
            AddNode("erp_sftp_sync", "ERP Cost Sync DAG", "airflow_spark", "Source", "Airflow batch ingestion of supplier shipping costs", "rows_loaded", "rows/run", 124000, 45);
            AddNode("debezium_orders_cdc", "Debezium Orders CDC", "kafka_cdc", "Ingestion", "WAL capture -> Kafka orders.events.v2", "cdc_lag_ms", "ms", 210, 4);
            AddNode("spark_sessionizer", "Spark Clickstream Sessionizer", "airflow_spark", "StreamCompute", "Structured Streaming window join & bot filter", "batch_latency_ms", "ms", 640, 12);
            AddNode("flink_orders_enrich", "Flink Orders Enricher", "kafka_cdc", "StreamCompute", "Schema-validated stream enrichment + DLQ router", "dlq_pct", "%", 0.02, 8);
            AddNode("dbt_core_marts", "dbt Revenue & Margin Marts", "warehouse_catalog", "Warehouse", "Builds mart_daily_revenue & executive_kpi_daily", "row_delta_pct", "%", 0.4, 15);
            AddNode("inventory_sync_svc", "Inventory Projection Worker", "logs_opensearch", "Serving", "Materializes real-time warehouse stock levels", "sync_lag_sec", "s", 1.8, 3);
            AddNode("ml_fraud_feature_store", "ML Fraud Feature Store", "warehouse_catalog", "Serving", "Online Redis/Feast features for fraud scoring", "feature_p99_ms", "ms", 85, 6);
            AddNode("exec_bi_dashboard", "Executive BI & Revenue SLA", "metrics_prometheus", "Serving", "Finance revenue & margin KPI monitoring", "kpi_deviation_pct", "%", 0.6, 5);

            Connect("pg_orders_primary", "debezium_orders_cdc", "WAL stream");
            Connect("debezium_orders_cdc", "flink_orders_enrich", "orders.events.v2");
            Connect("debezium_orders_cdc", "inventory_sync_svc", "stock_delta");
            Connect("flink_orders_enrich", "dbt_core_marts", "stg_orders");
            Connect("erp_sftp_sync", "dbt_core_marts", "fct_shipping_costs");
            Connect("dbt_core_marts", "exec_bi_dashboard", "kpi_marts");
            Connect("clickstream_edge", "spark_sessionizer", "clickstream.raw");
            Connect("spark_sessionizer", "ml_fraud_feature_store", "session_features");
            Connect("ml_fraud_feature_store", "exec_bi_dashboard", "fraud_loss_feed");
        }

        private void AddNode(string id, string name, string systemId, string layer, string role, string primaryMetric, string unit, double baseVal, double latencyBase)
        {
            PlatformNode n = new PlatformNode();
            n.id = id;
            n.name = name;
            n.systemId = systemId;
            n.layer = layer;
            n.role = role;
            n.status = "Healthy";
            n.primaryMetricName = primaryMetric;
            n.primaryMetricUnit = unit;
            n.baseline[primaryMetric] = baseVal;
            n.baseline["latency_ms"] = latencyBase;
            n.baseline["error_rate_pct"] = 0.05;
            n.baseline["cpu_pct"] = 32.0;
            n.baseline["mem_pct"] = 44.0;
            n.metrics[primaryMetric] = baseVal;
            n.metrics["latency_ms"] = latencyBase;
            n.metrics["error_rate_pct"] = 0.05;
            n.metrics["cpu_pct"] = 32.0;
            n.metrics["mem_pct"] = 44.0;
            for (int i = 0; i < 20; i++) n.primarySeries.Add(Math.Round(baseVal, 2));
            _nodes[id] = n;
        }

        private void Connect(string fromId, string toId, string label)
        {
            _nodes[fromId].downstreamIds.Add(toId);
            _nodes[toId].upstreamIds.Add(fromId);
            _edges.Add(new PlatformEdge { from = fromId, to = toId, label = label, health = "Healthy" });
        }

        public List<ScenarioDefinition> GetScenarios()
        {
            lock (_lock)
            {
                return new List<ScenarioDefinition>(_scenarios);
            }
        }

        public bool IsSimulationRunning()
        {
            lock (_lock) { return _simulationRunning; }
        }

        public void SetSimulationRunning(bool running)
        {
            lock (_lock) { _simulationRunning = running; }
        }

        public void ActivateScenario(string scenarioId)
        {
            lock (_lock)
            {
                _activeScenarioId = string.IsNullOrWhiteSpace(scenarioId) ? "healthy" : scenarioId.Trim();
                _customFaultType = null;
                _customTargetNodeId = null;
                _customSeverityScale = 1.0;
                _customNote = null;
                _customSignal = null;
                _incidentOnsetUtc = DateTime.UtcNow.AddMinutes(-9);
                _activeSignals.Clear();
                ResetSeriesToBaseline();
                for (int i = 0; i < 8; i++) AdvanceTickInternal();
                RebuildSignalsFromCurrentState();
            }
        }

        public AbnormalSignal InjectCustomFault(string faultType, string targetNodeId, double severityScale, string customNote)
        {
            lock (_lock)
            {
                if (string.IsNullOrWhiteSpace(targetNodeId) || !_nodes.ContainsKey(targetNodeId))
                {
                    targetNodeId = "pg_orders_primary";
                }
                _activeScenarioId = "custom_fault";
                _customFaultType = string.IsNullOrWhiteSpace(faultType) ? "SchemaCompatibility" : faultType.Trim();
                _customTargetNodeId = targetNodeId;
                _customSeverityScale = severityScale <= 0.2 ? 1.0 : Math.Min(3.0, severityScale);
                _customNote = customNote;
                _customSignal = null;
                _incidentOnsetUtc = DateTime.UtcNow.AddMinutes(-5);
                _activeSignals.Clear();
                ResetSeriesToBaseline();
                for (int i = 0; i < 6; i++) AdvanceTickInternal();
                RebuildSignalsFromCurrentState(customNote);
                return _activeSignals.Count > 0 ? _activeSignals[0] : null;
            }
        }

        public AbnormalSignal RegisterCustomSignal(AbnormalSignal customSig)
        {
            lock (_lock)
            {
                if (customSig == null) return null;
                if (string.IsNullOrWhiteSpace(customSig.signalId))
                    customSig.signalId = "SIG-CUSTOM-" + (_tickCount + 100);
                if (string.IsNullOrWhiteSpace(customSig.sourceNodeId) || !_nodes.ContainsKey(customSig.sourceNodeId))
                    customSig.sourceNodeId = "exec_bi_dashboard";
                if (string.IsNullOrWhiteSpace(customSig.sourceSystem))
                    customSig.sourceSystem = _nodes[customSig.sourceNodeId].systemId;
                if (string.IsNullOrWhiteSpace(customSig.metricName))
                    customSig.metricName = _nodes[customSig.sourceNodeId].primaryMetricName;
                if (string.IsNullOrWhiteSpace(customSig.detectedAt))
                    customSig.detectedAt = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ");
                if (customSig.baselineStd <= 0.001)
                    customSig.baselineStd = Math.Max(1.0, Math.Abs(customSig.baselineMean) * 0.08);
                if (Math.Abs(customSig.zScore) < 0.01)
                    customSig.zScore = Math.Round((customSig.observedValue - customSig.baselineMean) / customSig.baselineStd, 2);
                if (Math.Abs(customSig.deltaPct) < 0.01 && Math.Abs(customSig.baselineMean) > 0.0001)
                    customSig.deltaPct = Math.Round(((customSig.observedValue - customSig.baselineMean) / customSig.baselineMean) * 100.0, 1);
                if (string.IsNullOrWhiteSpace(customSig.severity))
                    customSig.severity = Math.Abs(customSig.zScore) >= 6.0 ? "P1-CRITICAL" : (Math.Abs(customSig.zScore) >= 3.5 ? "P2-HIGH" : "P3-WARN");
                customSig.scenarioId = "custom_signal";
                customSig.isCustom = true;

                if (customSig.symptoms.Count == 0)
                {
                    customSig.symptoms.Add(string.Format("{0} anomalous on {1}: observed {2} vs baseline {3} ({4} sigma)",
                        customSig.metricName, customSig.sourceNodeId, customSig.observedValue, customSig.baselineMean, customSig.zScore));
                }

                // Isolate simulation state to this custom signal so stale scenarios do not leak false forensic evidence
                _activeScenarioId = "custom_signal";
                _customFaultType = null;
                _customTargetNodeId = customSig.sourceNodeId;
                _customNote = customSig.title;
                _customSignal = customSig;
                _incidentOnsetUtc = DateTime.UtcNow.AddMinutes(-3);
                _activeSignals.Clear();
                ResetSeriesToBaseline();
                ApplyCustomSignalToNode(customSig);
                for (int i = 0; i < 4; i++) AdvanceTickInternal();

                _activeSignals.Insert(0, customSig);
                return customSig;
            }
        }

        private void ApplyCustomSignalToNode(AbnormalSignal customSig)
        {
            PlatformNode node = _nodes[customSig.sourceNodeId];
            string st = customSig.severity.StartsWith("P1") ? "Critical" : "Degraded";
            double lat = customSig.anomalyType == "latency_spike" ? Math.Max(node.baseline["latency_ms"] * 4.0, customSig.observedValue) : node.baseline["latency_ms"] * 2.2;
            double err = customSig.anomalyType == "error_rate" ? Math.Min(95.0, Math.Max(6.0, customSig.observedValue)) : 8.5;
            SetNodeState(customSig.sourceNodeId, st, customSig.observedValue, lat, err, 78, 72);
        }

        private void ResetSeriesToBaseline()
        {
            foreach (PlatformNode n in _nodes.Values)
            {
                n.status = "Healthy";
                n.primarySeries.Clear();
                double b = n.baseline[n.primaryMetricName];
                for (int i = 0; i < 16; i++)
                {
                    double jitter = b * ((_rng.NextDouble() - 0.5) * 0.03);
                    n.primarySeries.Add(Math.Round(Math.Max(0, b + jitter), 2));
                }
                foreach (KeyValuePair<string, double> kv in n.baseline)
                {
                    n.metrics[kv.Key] = kv.Value;
                }
            }
        }

        public void AdvanceTick()
        {
            lock (_lock)
            {
                AdvanceTickInternal();
            }
        }

        private void AdvanceTickInternal()
        {
            _tickCount++;

            // 1. Apply healthy stochastic baseline first
            foreach (PlatformNode n in _nodes.Values)
            {
                n.status = "Healthy";
                foreach (KeyValuePair<string, double> kv in n.baseline)
                {
                    double noise = kv.Value * ((_rng.NextDouble() - 0.5) * 0.05);
                    n.metrics[kv.Key] = Math.Round(Math.Max(0, kv.Value + noise), 2);
                }
            }

            // 2. Apply scenario or custom fault physics & propagate downstream
            if (_activeScenarioId == "scn_schema_drift")
            {
                // Upstream Postgres is completely healthy! Schema change came from checkout code deploying new payload
                SetNodeState("pg_orders_primary", "Healthy", 1435, 12, 0.04, 34, 46);
                SetNodeState("debezium_orders_cdc", "Healthy", 218, 5, 0.05, 38, 49);
                SetNodeState("flink_orders_enrich", "Critical", 42.3, 41, 42.3, 52, 61);
                SetNodeState("dbt_core_marts", "Critical", -41.8, 19, 1.2, 41, 55);
                SetNodeState("exec_bi_dashboard", "Critical", -42.1, 6, 0.0, 29, 41);
            }
            else if (_activeScenarioId == "scn_hotkey_skew")
            {
                SetNodeState("clickstream_edge", "Degraded", 79400, 38, 0.4, 67, 58);
                SetNodeState("spark_sessionizer", "Critical", 14800, 14800, 31.5, 96, 98);
                SetNodeState("ml_fraud_feature_store", "Critical", 4210, 4210, 14.2, 44, 49);
                SetNodeState("exec_bi_dashboard", "Degraded", 18.5, 12, 0.2, 30, 42);
            }
            else if (_activeScenarioId == "scn_late_partition")
            {
                SetNodeState("erp_sftp_sync", "Critical", 0, 180, 100.0, 14, 29);
                SetNodeState("dbt_core_marts", "Degraded", -0.2, 11, 0.0, 39, 52);
                SetNodeState("exec_bi_dashboard", "Critical", 18.4, 5, 0.0, 31, 44);
            }
            else if (_activeScenarioId == "scn_replica_lock")
            {
                SetNodeState("pg_orders_primary", "Critical", 495, 1840, 24.5, 91, 88);
                SetNodeState("debezium_orders_cdc", "Critical", 1140000, 920, 18.0, 74, 79);
                SetNodeState("inventory_sync_svc", "Critical", 1142, 650, 28.4, 83, 76);
                SetNodeState("flink_orders_enrich", "Degraded", 0.9, 64, 1.5, 48, 56);
            }
            else if (_activeScenarioId == "scn_partial_evidence")
            {
                SetNodeState("clickstream_edge", "Critical", 42680, 195, 12.4, 72, 81);
                SetNodeState("spark_sessionizer", "Degraded", 1320, 1320, 3.1, 58, 63);
                SetNodeState("ml_fraud_feature_store", "Degraded", 245, 245, 1.8, 39, 46);
            }
            else if (_activeScenarioId == "custom_fault" && !string.IsNullOrEmpty(_customTargetNodeId))
            {
                ApplyCustomFaultPropagation(_customFaultType, _customTargetNodeId, _customSeverityScale);
            }
            else if (_activeScenarioId == "custom_signal" && _customSignal != null)
            {
                ApplyCustomSignalToNode(_customSignal);
            }

            // 3. Append latest primary metric point to rolling series & update edge health
            foreach (PlatformNode n in _nodes.Values)
            {
                double val = n.metrics[n.primaryMetricName];
                n.primarySeries.Add(Math.Round(val, 2));
                if (n.primarySeries.Count > 24) n.primarySeries.RemoveAt(0);
            }

            foreach (PlatformEdge e in _edges)
            {
                string srcStatus = _nodes[e.from].status;
                string dstStatus = _nodes[e.to].status;
                if (srcStatus == "Critical" || dstStatus == "Critical") e.health = "Critical";
                else if (srcStatus == "Degraded" || dstStatus == "Degraded") e.health = "Degraded";
                else e.health = "Healthy";
            }
        }

        private void ApplyCustomFaultPropagation(string faultType, string rootId, double scale)
        {
            PlatformNode root = _nodes[rootId];
            double b = root.baseline[root.primaryMetricName];
            if (faultType == "SchemaCompatibility")
            {
                double dlqVal = root.primaryMetricName == "dlq_pct" ? Math.Min(75.0, 28.0 * scale) : b * Math.Max(0.4, 1.0 - 0.35 * scale);
                SetNodeState(rootId, "Critical", dlqVal, root.baseline["latency_ms"] * 1.4, Math.Min(65, 25 * scale), 55, 62);
            }
            else if (faultType == "DataSkewOOM")
            {
                SetNodeState(rootId, "Critical", b * (1.0 + 4.5 * scale), root.baseline["latency_ms"] * (3.0 * scale), 18 * scale, 95, 97);
            }
            else if (faultType == "LateArrivingData")
            {
                SetNodeState(rootId, "Critical", 0, root.baseline["latency_ms"] * 2.5, 95.0, 18, 30);
            }
            else
            {
                SetNodeState(rootId, "Critical", b * (1.0 + 2.8 * scale), root.baseline["latency_ms"] * (4.0 * scale), 22 * scale, 89, 86);
            }

            // Propagate downstream along DAG
            Queue<string> q = new Queue<string>();
            HashSet<string> visited = new HashSet<string>();
            visited.Add(rootId);
            foreach (string child in root.downstreamIds) q.Enqueue(child);
            int hop = 1;
            while (q.Count > 0)
            {
                int levelCount = q.Count;
                for (int i = 0; i < levelCount; i++)
                {
                    string curId = q.Dequeue();
                    if (!visited.Add(curId)) continue;
                    PlatformNode cur = _nodes[curId];
                    double cb = cur.baseline[cur.primaryMetricName];
                    double factor = Math.Max(0.25, 1.0 - 0.2 * hop);
                    if (faultType == "SchemaCompatibility" || faultType == "LateArrivingData")
                    {
                        double distorted = cur.primaryMetricName.Contains("deviation") || cur.primaryMetricName.Contains("delta")
                            ? -34.0 * scale * factor
                            : cb * Math.Max(0.45, 1.0 - 0.38 * scale * factor);
                        SetNodeState(curId, hop == 1 ? "Critical" : "Degraded", distorted, cur.baseline["latency_ms"] * (1.2 + factor), 5.0 * factor, 42, 51);
                    }
                    else
                    {
                        SetNodeState(curId, hop == 1 ? "Critical" : "Degraded", cb * (1.0 + 3.2 * scale * factor), cur.baseline["latency_ms"] * (1.0 + 3.0 * scale * factor), 9.0 * scale * factor, 65, 70);
                    }
                    foreach (string next in cur.downstreamIds) q.Enqueue(next);
                }
                hop++;
            }
        }

        private void SetNodeState(string id, string status, double primaryVal, double latencyMs, double errPct, double cpu, double mem)
        {
            PlatformNode n = _nodes[id];
            n.status = status;
            double jitter = 1.0 + ((_rng.NextDouble() - 0.5) * 0.04);
            n.metrics[n.primaryMetricName] = Math.Round(primaryVal * jitter, 2);
            n.metrics["latency_ms"] = Math.Round(Math.Max(1, latencyMs * jitter), 1);
            n.metrics["error_rate_pct"] = Math.Round(Math.Max(0, Math.Min(100, errPct * jitter)), 2);
            n.metrics["cpu_pct"] = Math.Round(Math.Max(5, Math.Min(99.5, cpu * jitter)), 1);
            n.metrics["mem_pct"] = Math.Round(Math.Max(10, Math.Min(99.5, mem * jitter)), 1);
        }

        private void RebuildSignalsFromCurrentState(string customNote = null)
        {
            _activeSignals.Clear();
            string detected = DateTime.UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ");

            if (_activeScenarioId == "scn_schema_drift")
            {
                _activeSignals.Add(MakeSignal("SIG-9041", "Executive Revenue Mart Dropped -42.1% (SLA Breach)", "exec_bi_dashboard", "metrics_prometheus",
                    "kpi_deviation_pct", -42.1, 0.6, 2.8, "P1-CRITICAL", "volume_drop", detected,
                    new List<string> { "mart_daily_revenue row count down 42.1% vs 7d baseline", "Executive BI revenue KPI stale / under-reported", "Orders OLTP checkout QPS appears normal" }));
            }
            else if (_activeScenarioId == "scn_hotkey_skew")
            {
                _activeSignals.Add(MakeSignal("SIG-9042", "ML Fraud Feature Store p99 Latency Spiked 4,210ms", "ml_fraud_feature_store", "warehouse_catalog",
                    "feature_p99_ms", 4210.0, 85.0, 19.0, "P1-CRITICAL", "latency_spike", detected,
                    new List<string> { "Fraud model feature freshness delayed > 15m", "Online feature read p99 jumped 49x (85ms -> 4,210ms)", "14.2% scoring fallback rate triggered" }));
            }
            else if (_activeScenarioId == "scn_late_partition")
            {
                _activeSignals.Add(MakeSignal("SIG-9043", "Gross Margin KPI Warped +18.4 pts Despite Normal Orders", "exec_bi_dashboard", "metrics_prometheus",
                    "kpi_deviation_pct", 18.4, 0.6, 1.9, "P1-CRITICAL", "metric_distortion", detected,
                    new List<string> { "executive_kpi_daily gross_margin_pct spiked +18.4 percentage points", "dbt_core_marts completed green on schedule", "No pricing deployments in checkout service" }));
            }
            else if (_activeScenarioId == "scn_replica_lock")
            {
                _activeSignals.Add(MakeSignal("SIG-9044", "Inventory Sync Lagged 1,142s (19 min Staleness)", "inventory_sync_svc", "logs_opensearch",
                    "sync_lag_sec", 1142.0, 1.8, 0.9, "P1-CRITICAL", "staleness_lag", detected,
                    new List<string> { "Inventory API serving 19-minute stale stock counts", "28.4% worker request timeout errors", "Downstream checkout oversell guard triggered" }));
            }
            else if (_activeScenarioId == "scn_partial_evidence")
            {
                _activeSignals.Add(MakeSignal("SIG-9045", "EU-West Edge Ingestion 12.4% Error Rate / Drop", "clickstream_edge", "kafka_cdc",
                    "error_rate_pct", 12.4, 0.05, 0.8, "P2-HIGH", "error_rate", detected,
                    new List<string> { "Intermittent HTTP 502s at eu-west edge collector", "Ingress throughput dropped ~12%", "Partial log delivery alert active on log shipper" }));
            }
            else if (_activeScenarioId == "custom_fault" && !string.IsNullOrEmpty(_customTargetNodeId))
            {
                // Pick furthest degraded leaf downstream as symptom node
                string symptomId = FindMostDownstreamDegradedNode(_customTargetNodeId);
                PlatformNode sym = _nodes[symptomId];
                double obs = sym.metrics[sym.primaryMetricName];
                double baseVal = sym.baseline[sym.primaryMetricName];
                double std = Math.Max(0.8, Math.Abs(baseVal) * 0.08);
                List<string> syms = new List<string>
                {
                    string.Format("Custom injected fault '{0}' propagated to {1}", _customFaultType, sym.name),
                    string.Format("{0} moved from baseline {1} to {2} {3}", sym.primaryMetricName, baseVal, obs, sym.primaryMetricUnit)
                };
                if (!string.IsNullOrWhiteSpace(customNote)) syms.Add("Operator note: " + customNote);
                _activeSignals.Add(MakeSignal("SIG-CUSTOM-" + _tickCount,
                    string.Format("Anomaly on {0}: {1}", sym.name, sym.primaryMetricName),
                    symptomId, sym.systemId, sym.primaryMetricName, obs, baseVal, std,
                    "P1-CRITICAL", MapFaultToAnomalyType(_customFaultType), detected, syms));
            }
        }

        private string FindMostDownstreamDegradedNode(string startId)
        {
            string chosen = startId;
            Queue<string> q = new Queue<string>();
            HashSet<string> visited = new HashSet<string>();
            q.Enqueue(startId);
            while (q.Count > 0)
            {
                string cur = q.Dequeue();
                if (!visited.Add(cur)) continue;
                if (_nodes[cur].status != "Healthy") chosen = cur;
                foreach (string d in _nodes[cur].downstreamIds) q.Enqueue(d);
            }
            return chosen;
        }

        private static string MapFaultToAnomalyType(string faultType)
        {
            if (faultType == "SchemaCompatibility") return "volume_drop";
            if (faultType == "DataSkewOOM") return "latency_spike";
            if (faultType == "LateArrivingData") return "metric_distortion";
            return "staleness_lag";
        }

        private AbnormalSignal MakeSignal(string id, string title, string nodeId, string sysId, string metric, double obs, double mean, double std, string sev, string type, string detectedAt, List<string> symptoms)
        {
            double z = Math.Round((obs - mean) / Math.Max(0.1, std), 1);
            double delta = Math.Abs(mean) > 0.001 ? Math.Round(((obs - mean) / mean) * 100.0, 1) : Math.Round(obs * 100.0, 1);
            AbnormalSignal s = new AbnormalSignal
            {
                signalId = id,
                title = title,
                sourceNodeId = nodeId,
                sourceSystem = sysId,
                metricName = metric,
                observedValue = obs,
                baselineMean = mean,
                baselineStd = std,
                zScore = z,
                deltaPct = delta,
                severity = sev,
                anomalyType = type,
                detectedAt = detectedAt,
                symptoms = symptoms,
                scenarioId = _activeScenarioId,
                isCustom = false
            };
            return s;
        }

        public Dictionary<string, object> GetPlatformStateSnapshot()
        {
            lock (_lock)
            {
                List<PlatformNode> nodeList = new List<PlatformNode>();
                string[] orderedIds = new string[]
                {
                    "pg_orders_primary", "clickstream_edge", "erp_sftp_sync",
                    "debezium_orders_cdc", "spark_sessionizer", "flink_orders_enrich",
                    "dbt_core_marts", "inventory_sync_svc", "ml_fraud_feature_store", "exec_bi_dashboard"
                };
                foreach (string id in orderedIds) nodeList.Add(_nodes[id]);

                Dictionary<string, object> snap = new Dictionary<string, object>();
                int healthyCnt = 0;
                int degradedCnt = 0;
                int criticalCnt = 0;
                foreach (PlatformNode pn in nodeList)
                {
                    if (pn.status == "Critical") criticalCnt++;
                    else if (pn.status == "Degraded") degradedCnt++;
                    else healthyCnt++;
                }

                snap["tickCount"] = _tickCount;
                snap["simulationRunning"] = _simulationRunning;
                snap["activeScenarioId"] = _activeScenarioId;
                snap["customFaultType"] = _customFaultType;
                snap["customTargetNodeId"] = _customTargetNodeId;
                snap["customNote"] = _customNote;
                snap["healthyCount"] = healthyCnt;
                snap["degradedCount"] = degradedCnt;
                snap["criticalCount"] = criticalCnt;
                snap["platformHealthPct"] = (int)Math.Round((healthyCnt * 100.0) / Math.Max(1, nodeList.Count));
                snap["incidentOnsetUtc"] = _incidentOnsetUtc.ToString("yyyy-MM-ddTHH:mm:ssZ");
                snap["nodes"] = nodeList;
                snap["edges"] = new List<PlatformEdge>(_edges);
                snap["activeSignals"] = new List<AbnormalSignal>(_activeSignals);
                return snap;
            }
        }

        public AbnormalSignal GetSignalById(string signalId)
        {
            lock (_lock)
            {
                foreach (AbnormalSignal s in _activeSignals)
                {
                    if (s.signalId == signalId) return s;
                }
                return _activeSignals.Count > 0 ? _activeSignals[0] : null;
            }
        }

        /// <summary>
        /// Internal read-only connector execution surface. ONLY invoked by ReadOnlyToolGateway after ReadOnlyPolicyGuard passes.
        /// </summary>
        internal ToolExecutionResponse ExecuteReadOnlyQueryInternal(ReadOnlyToolRequest req, ReadOnlyPolicyResult policy)
        {
            Stopwatch sw = Stopwatch.StartNew();
            ToolExecutionResponse resp = new ToolExecutionResponse();
            resp.callId = req.callId;
            resp.policy = policy;
            resp.ok = true;

            lock (_lock)
            {
                string sys = req.systemId.Trim().ToLowerInvariant();
                string op = req.operation.Trim().ToUpperInvariant();
                string nodeId = req.targetNodeId ?? "";
                string query = policy.sanitizedQuery ?? req.query ?? "";

                if (sys == "metrics_prometheus")
                {
                    HandleMetricsQuery(op, nodeId, query, resp);
                }
                else if (sys == "warehouse_catalog")
                {
                    HandleWarehouseQuery(op, nodeId, query, resp);
                }
                else if (sys == "kafka_cdc")
                {
                    HandleKafkaQuery(op, nodeId, query, resp);
                }
                else if (sys == "airflow_spark")
                {
                    HandleAirflowSparkQuery(op, nodeId, query, resp);
                }
                else if (sys == "logs_opensearch")
                {
                    HandleLogsQuery(op, nodeId, query, resp);
                }
                else if (sys == "change_git_ops")
                {
                    HandleChangeOpsQuery(op, nodeId, query, resp);
                }
            }

            sw.Stop();
            return resp;
        }

        private void HandleMetricsQuery(string op, string nodeId, string query, ToolExecutionResponse resp)
        {
            List<Dictionary<string, object>> nodeMetrics = new List<Dictionary<string, object>>();
            if (!string.IsNullOrEmpty(nodeId) && _nodes.ContainsKey(nodeId))
            {
                nodeMetrics.Add(BuildMetricRow(_nodes[nodeId]));
            }
            else
            {
                foreach (PlatformNode n in _nodes.Values) nodeMetrics.Add(BuildMetricRow(n));
            }
            resp.data["series"] = nodeMetrics;
            resp.data["incidentOnset"] = _incidentOnsetUtc.ToString("yyyy-MM-ddTHH:mm:ssZ");
            resp.rowCount = nodeMetrics.Count;

            if (nodeMetrics.Count == 1)
            {
                Dictionary<string, object> row = nodeMetrics[0];
                resp.summary = string.Format("Node {0} ({1}): status={2}, {3}={4} {5} (baseline {6}, z={7}), err={8}%, lat={9}ms",
                    row["nodeId"], row["systemId"], row["status"], row["primaryMetric"], row["observedValue"],
                    row["unit"], row["baselineValue"], row["zScore"], row["errorRatePct"], row["latencyMs"]);
            }
            else
            {
                int degraded = 0;
                foreach (Dictionary<string, object> r in nodeMetrics)
                {
                    if ((string)r["status"] != "Healthy") degraded++;
                }
                resp.summary = string.Format("Cluster metric scan across {0} nodes: {1} degraded/critical, {2} healthy.",
                    nodeMetrics.Count, degraded, nodeMetrics.Count - degraded);
            }
        }

        private Dictionary<string, object> BuildMetricRow(PlatformNode n)
        {
            double obs = n.metrics[n.primaryMetricName];
            double b = n.baseline[n.primaryMetricName];
            double std = Math.Max(0.5, Math.Abs(b) * 0.06);
            double z = Math.Round((obs - b) / std, 2);
            Dictionary<string, object> row = new Dictionary<string, object>();
            row["nodeId"] = n.id;
            row["name"] = n.name;
            row["systemId"] = n.systemId;
            row["status"] = n.status;
            row["primaryMetric"] = n.primaryMetricName;
            row["unit"] = n.primaryMetricUnit;
            row["observedValue"] = obs;
            row["baselineValue"] = b;
            row["zScore"] = z;
            row["latencyMs"] = n.metrics["latency_ms"];
            row["errorRatePct"] = n.metrics["error_rate_pct"];
            row["cpuPct"] = n.metrics["cpu_pct"];
            row["memPct"] = n.metrics["mem_pct"];
            row["recentSeries"] = n.primarySeries;
            return row;
        }

        private void HandleWarehouseQuery(string op, string nodeId, string query, ToolExecutionResponse resp)
        {
            if (op == "GET_LINEAGE")
            {
                string start = string.IsNullOrEmpty(nodeId) || !_nodes.ContainsKey(nodeId) ? "exec_bi_dashboard" : nodeId;
                List<string> upstream = WalkUpstream(start);
                List<string> downstream = WalkDownstream(start);
                resp.data["focusNode"] = start;
                resp.data["upstreamChain"] = upstream;
                resp.data["downstreamChain"] = downstream;
                resp.data["edges"] = _edges;
                resp.rowCount = upstream.Count + downstream.Count;
                resp.summary = string.Format("Lineage from {0}: {1} upstream nodes [{2}], {3} downstream consumers.",
                    start, upstream.Count, string.Join(" -> ", upstream.ToArray()), downstream.Count);
                return;
            }

            if (op == "DESCRIBE" || op == "DIFF_SCHEMA")
            {
                bool schemaDrift = _activeScenarioId == "scn_schema_drift" || (_activeScenarioId == "custom_fault" && _customFaultType == "SchemaCompatibility");
                bool latePart = _activeScenarioId == "scn_late_partition" || (_activeScenarioId == "custom_fault" && _customFaultType == "LateArrivingData");
                bool replicaLock = _activeScenarioId == "scn_replica_lock" || (_activeScenarioId == "custom_fault" && _customFaultType == "ResourceContention");

                resp.data["tablesChecked"] = new string[] { "pg.orders", "wh.stg_orders", "wh.fct_shipping_costs", "wh.mart_daily_revenue", "wh.executive_kpi_daily" };
                if (schemaDrift)
                {
                    resp.data["schemaMismatchFound"] = true;
                    resp.data["table"] = "pg.orders / orders.events.v2";
                    resp.data["breakingColumn"] = "discount_cents";
                    resp.data["expectedType"] = "INT64 (Schema v14)";
                    resp.data["observedPayloadType"] = "STRUCT<amount: INT64, currency: STRING> (Unregistered v15 payload)";
                    resp.data["compatibilityMode"] = "BACKWARD (Violated at 09:04Z)";
                    resp.rowCount = 2;
                    resp.summary = "BREAKING SCHEMA DRIFT detected on column 'discount_cents': expected INT64 (v14), producer emits JSON object {amount, currency}.";
                }
                else if (latePart)
                {
                    resp.data["schemaMismatchFound"] = false;
                    resp.data["partitionAudit"] = new Dictionary<string, object>
                    {
                        { "table", "wh.fct_shipping_costs" },
                        { "expectedPartition", DateTime.UtcNow.ToString("yyyy-MM-dd") },
                        { "rowCount", 0 },
                        { "expectedAvgRows", 124000 },
                        { "dbtSourceFreshnessWarn", false },
                        { "joinBehavior", "LEFT JOIN defaulted missing shipping_cost to COALESCE(cost, 0.0)" }
                    };
                    resp.rowCount = 1;
                    resp.summary = "Partition audit: wh.fct_shipping_costs partition for today has 0 rows (expected ~124k), causing dbt LEFT JOIN to default shipping costs to 0.0.";
                }
                else if (replicaLock)
                {
                    resp.data["schemaMismatchFound"] = false;
                    resp.data["pgActivitySummary"] = new Dictionary<string, object>
                    {
                        { "maxConnections", 100 },
                        { "activeConnections", 98 },
                        { "analyticsAdhocPoolConns", 85 },
                        { "blockedLocks", 19 },
                        { "blockingQuerySample", "SELECT customer_id, SUM(total) FROM orders_archive WHERE note LIKE '%promo%' GROUP BY 1 (SeqScan running 21m)" },
                        { "lockMode", "AccessShareLock + IOPS 99% saturation" }
                    };
                    resp.rowCount = 3;
                    resp.summary = "Postgres read-replica pool saturated (98/100 conns; 85 held by unindexed analytics-adhoc-pool SeqScans), starving Debezium CDC snapshot queries.";
                }
                else
                {
                    resp.data["schemaMismatchFound"] = false;
                    resp.data["partitionRowCountsNormal"] = true;
                    resp.rowCount = 5;
                    resp.summary = "Warehouse schemas and partition row counts match historical profiles; no schema mismatch found.";
                }
                return;
            }

            // Default SELECT query on warehouse tables
            if (_activeScenarioId == "scn_schema_drift")
            {
                resp.data["rows"] = new List<Dictionary<string, object>>
                {
                    new Dictionary<string, object> { { "table", "pg.orders (source)" }, { "last_1h_rows", 18420 }, { "expected_1h_rows", 18350 }, { "delta_pct", 0.4 } },
                    new Dictionary<string, object> { { "table", "wh.stg_orders" }, { "last_1h_rows", 10628 }, { "expected_1h_rows", 18350 }, { "delta_pct", -42.1 } },
                    new Dictionary<string, object> { { "table", "wh.mart_daily_revenue" }, { "last_1h_rows", 10610 }, { "expected_1h_rows", 18350 }, { "delta_pct", -42.2 } }
                };
                resp.rowCount = 3;
                resp.summary = "Row reconciliation: pg.orders source has normal 18,420 rows/hr (+0.4%), while wh.stg_orders dropped to 10,628 rows/hr (-42.1%). Drop happens between CDC and warehouse staging.";
            }
            else if (_activeScenarioId == "scn_late_partition" || (_activeScenarioId == "custom_fault" && _customFaultType == "LateArrivingData"))
            {
                resp.data["rows"] = new List<Dictionary<string, object>>
                {
                    new Dictionary<string, object> { { "table", "wh.stg_orders" }, { "rows_today", 91400 }, { "avg_unit_price", 68.40 }, { "null_shipping_pct", 0.0 } },
                    new Dictionary<string, object> { { "table", "wh.fct_shipping_costs" }, { "rows_today", 0 }, { "expected_rows", 124000 }, { "partition_status", "MISSING" } },
                    new Dictionary<string, object> { { "table", "wh.executive_kpi_daily" }, { "gross_margin_pct", 61.2 }, { "baseline_margin_pct", 42.8 }, { "zero_cost_order_pct", 100.0 } }
                };
                resp.rowCount = 3;
                resp.summary = "KPI reconciliation: stg_orders prices are normal ($68.40), but fct_shipping_costs has 0 rows today -> 100% of orders in executive_kpi_daily received 0.0 shipping cost.";
            }
            else
            {
                resp.data["rows"] = new List<Dictionary<string, object>>
                {
                    new Dictionary<string, object> { { "table", "wh.mart_daily_revenue" }, { "status", "ok" }, { "freshness_min", 4 } }
                };
                resp.rowCount = 1;
                resp.summary = "Warehouse table query succeeded; order pricing and volume baselines are within expected bounds.";
            }
        }

        private void HandleKafkaQuery(string op, string nodeId, string query, ToolExecutionResponse resp)
        {
            bool isSchema = _activeScenarioId == "scn_schema_drift" || (_activeScenarioId == "custom_fault" && _customFaultType == "SchemaCompatibility");
            bool isSkew = _activeScenarioId == "scn_hotkey_skew" || (_activeScenarioId == "custom_fault" && _customFaultType == "DataSkewOOM");
            bool isLock = _activeScenarioId == "scn_replica_lock" || (_activeScenarioId == "custom_fault" && _customFaultType == "ResourceContention");

            if (isSchema)
            {
                resp.data["topic"] = "orders.events.v2";
                resp.data["consumerGroup"] = "flink-orders-enrich-cg";
                resp.data["consumerLag"] = 14;
                resp.data["brokerHealth"] = "All 6 brokers online, ISR=3";
                resp.data["dlqTopic"] = "orders.dlq";
                resp.data["dlqRatePct"] = 42.3;
                resp.data["dlqMessagesLast15m"] = 7792;
                resp.data["sampleDlqReason"] = "Avro/JsonDeserializationException: cannot deserialize field 'discount_cents' (expected int64, got Object{amount,currency})";
                resp.rowCount = 4;
                resp.summary = "Kafka orders.events.v2 consumer lag is low (14 msgs) and brokers healthy, BUT 42.3% (7,792 msgs) were diverted to orders.dlq due to discount_cents type mismatch.";
            }
            else if (isSkew)
            {
                resp.data["topic"] = "clickstream.raw";
                resp.data["partitionCount"] = 12;
                resp.data["totalIngressEps"] = 79400;
                resp.data["partitionDistribution"] = new Dictionary<string, object>
                {
                    { "partition_7_eps", 74636 },
                    { "partition_7_share_pct", 94.0 },
                    { "other_11_partitions_avg_eps", 433 },
                    { "topHotKey", "tenant_id=null / client_id=bot_9921 (94% of traffic)" }
                };
                resp.rowCount = 12;
                resp.summary = "Severe partition skew in clickstream.raw: partition 7 receives 94.0% of total traffic (74,636 ev/s) keyed by 'tenant_id=null / bot_9921'.";
            }
            else if (isLock)
            {
                resp.data["connector"] = "debezium-pg-orders";
                resp.data["kafkaBrokerHealth"] = "Healthy (0 rebalances)";
                resp.data["debeziumStatus"] = "DEGRADED_READ_TIMEOUT";
                resp.data["walReplicationDelaySec"] = 1140;
                resp.data["lastCheckpointFailure"] = "PSQLException: canceling statement due to lock timeout on replica";
                resp.rowCount = 2;
                resp.summary = "Kafka brokers healthy with 0 consumer rebalances; Debezium connector degraded due to Postgres replica lock/statement timeout (WAL delay 1,140s).";
            }
            else if (_activeScenarioId == "scn_partial_evidence")
            {
                resp.data["edgeNode"] = "eu-west-collector-04";
                resp.data["http502Pct"] = 12.4;
                resp.data["tlsHandshakeP99Ms"] = 1480;
                resp.data["kafkaBrokerHealth"] = "Healthy";
                resp.data["batchMaxBytesSetting"] = "Raised from 1MB -> 8MB at 08:49Z";
                resp.rowCount = 3;
                resp.summary = "Edge collector eu-west shows 12.4% HTTP 502 and elevated TLS handshake latency (1,480ms), concurrent with batch_max_bytes=8MB change; Kafka brokers downstream are healthy.";
            }
            else
            {
                resp.data["consumerLag"] = 18;
                resp.data["dlqRatePct"] = 0.02;
                resp.data["brokerHealth"] = "Healthy";
                resp.data["skewRatio"] = 1.08;
                resp.rowCount = 2;
                resp.summary = "Kafka & CDC connectors healthy: consumer lag 18, DLQ rate 0.02%, balanced partition distribution.";
            }
        }

        private void HandleAirflowSparkQuery(string op, string nodeId, string query, ToolExecutionResponse resp)
        {
            bool isSkew = _activeScenarioId == "scn_hotkey_skew" || (_activeScenarioId == "custom_fault" && _customFaultType == "DataSkewOOM");
            bool isLate = _activeScenarioId == "scn_late_partition" || (_activeScenarioId == "custom_fault" && _customFaultType == "LateArrivingData");

            if (isSkew)
            {
                resp.data["job"] = "spark-clickstream-sessionizer";
                resp.data["stage4Status"] = "RETRYING (4/4 failed executors)";
                resp.data["shuffleSpillDiskGb"] = 48.6;
                resp.data["executorOomExitCode137"] = 11;
                resp.data["skewTaskDurationMaxMs"] = 148200;
                resp.data["medianTaskDurationMs"] = 390;
                resp.rowCount = 3;
                resp.summary = "Spark Stage 4 exhibits extreme straggler skew (max task 148.2s vs median 390ms), 48.6GB shuffle spill to disk, and 11 Executor OOM kills (ExitCode 137).";
            }
            else if (isLate)
            {
                resp.data["dags"] = new List<Dictionary<string, object>>
                {
                    new Dictionary<string, object> { { "dagId", "erp_cost_sync" }, { "scheduled", "04:00Z" }, { "state", "RETRYING / UPSTREAM_RATE_LIMITED" }, { "error", "SFTP Gateway HTTP 429 Too Many Requests" }, { "rowsLoaded", 0 } },
                    new Dictionary<string, object> { { "dagId", "dbt_core_marts" }, { "scheduled", "06:00Z" }, { "state", "SUCCESS (11s)" }, { "warning", "Source freshness gate bypassed (warn_if_missing_source=false)" } }
                };
                resp.rowCount = 2;
                resp.summary = "Airflow DAG erp_cost_sync failed/stalled at 04:00Z on HTTP 429 (0 rows loaded), while downstream dbt_core_marts ran at 06:00Z and marked SUCCESS without blocking on missing source.";
            }
            else
            {
                resp.data["dags"] = new List<Dictionary<string, object>>
                {
                    new Dictionary<string, object> { { "dagId", "erp_cost_sync" }, { "state", "SUCCESS" } },
                    new Dictionary<string, object> { { "dagId", "dbt_core_marts" }, { "state", "SUCCESS" } }
                };
                resp.data["sparkExecutorOomCount"] = 0;
                resp.rowCount = 2;
                resp.summary = "Airflow DAGs and Spark streaming executors healthy; 0 OOM kills and 0 failed upstream runs.";
            }
        }

        private void HandleLogsQuery(string op, string nodeId, string query, ToolExecutionResponse resp)
        {
            List<Dictionary<string, object>> logs = new List<Dictionary<string, object>>();
            double completeness = 1.0;

            if (_activeScenarioId == "scn_schema_drift")
            {
                logs.Add(LogEntry("09:05:12Z", "flink_orders_enrich", "ERROR", "SchemaParseException: field 'discount_cents' expected INT64, received START_OBJECT {amount:500,currency:'USD'}. Routed event to orders.dlq."));
                logs.Add(LogEntry("09:05:18Z", "flink_orders_enrich", "WARN", "DLQ threshold exceeded (>5%): 42.3% of messages on topic orders.events.v2 failing schema validation."));
                logs.Add(LogEntry("09:06:01Z", "dbt_core_marts", "INFO", "mart_daily_revenue built 10,610 rows (no SQL errors; upstream stg_orders truncated by DLQ routing)."));
            }
            else if (_activeScenarioId == "scn_hotkey_skew")
            {
                logs.Add(LogEntry("09:06:40Z", "spark_sessionizer", "ERROR", "Container killed by YARN/K8s for exceeding memory limits (ExitCode 137) during SkewedJoin partition_id=7 (key=null/bot_9921)."));
                logs.Add(LogEntry("09:07:02Z", "ml_fraud_feature_store", "WARN", "Feature freshness SLA breached (>900s): upstream spark_sessionizer micro-batch stalled; Redis CPU 18%, Mem 41% (healthy)."));
            }
            else if (_activeScenarioId == "scn_late_partition")
            {
                logs.Add(LogEntry("04:02:11Z", "erp_sftp_sync", "ERROR", "SFTPRateLimitException: HTTP 429 from partner ERP gateway; backing off 180m."));
                logs.Add(LogEntry("06:00:14Z", "dbt_core_marts", "WARN", "dbt source freshness check skipped on erp.fct_shipping_costs; LEFT JOIN produced 100% coalesced 0.0 shipping cost."));
            }
            else if (_activeScenarioId == "scn_replica_lock")
            {
                logs.Add(LogEntry("09:03:45Z", "pg_orders_primary", "WARN", "Connection pool at 98/100; 85 connections held by role='analytics_adhoc' running unindexed SeqScan on orders_archive."));
                logs.Add(LogEntry("09:04:10Z", "debezium_orders_cdc", "ERROR", "PSQLException: FATAL remaining connection slots are reserved / lock wait timeout exceeded."));
                logs.Add(LogEntry("09:04:33Z", "inventory_sync_svc", "ERROR", "RetryStormAlert: 12 pods retrying failed DB/CDC sync every 200ms without jitter, multiplying replica load."));
            }
            else if (_activeScenarioId == "scn_partial_evidence")
            {
                completeness = 0.38;
                logs.Add(LogEntry("08:52:10Z", "clickstream_edge", "WARN", "LogShipperBackpressure: fluent-bit ring buffer full on eu-west-collector-04; 62% of recent log events dropped."));
                logs.Add(LogEntry("08:54:04Z", "clickstream_edge", "ERROR", "Upstream proxy HTTP 502 / TLS handshake timeout (1,480ms) on 12.4% of eu-west batch uploads."));
            }
            else if (_activeScenarioId == "custom_fault")
            {
                string detail = string.Format("Injected fault '{0}' active on {1}; downstream anomalies propagating.", _customFaultType, _customTargetNodeId);
                if (_customFaultType == "SchemaCompatibility") detail = "SchemaParseException: field 'discount_cents' type mismatch on " + _customTargetNodeId;
                else if (_customFaultType == "DataSkewOOM") detail = "Container killed for exceeding memory limits (ExitCode 137) during SkewedJoin on " + _customTargetNodeId;
                else if (_customFaultType == "LateArrivingData") detail = "SFTPRateLimitException: HTTP 429 delayed upstream batch on " + _customTargetNodeId;
                else if (_customFaultType == "ResourceContention") detail = "RetryStormAlert: connection slots exhausted / lock timeout on " + _customTargetNodeId;
                logs.Add(LogEntry("09:08:00Z", _customTargetNodeId ?? "platform", "ERROR", detail));
            }
            else if (_activeScenarioId == "custom_signal" && _customSignal != null)
            {
                logs.Add(LogEntry("09:09:00Z", _customSignal.sourceNodeId, "ERROR",
                    string.Format("LocalServingRegression: Custom anomaly on {0} ({1}={2} vs baseline {3}, Z={4}): {5}",
                        _customSignal.sourceNodeId, _customSignal.metricName, _customSignal.observedValue, _customSignal.baselineMean, _customSignal.zScore, _customSignal.title)));
            }
            else
            {
                logs.Add(LogEntry("09:10:00Z", "platform", "INFO", "All services emitting healthy heartbeat logs; 0 error bursts."));
            }

            resp.data["logs"] = logs;
            resp.data["logCompletenessRatio"] = completeness;
            resp.rowCount = logs.Count;
            if (completeness < 0.7)
            {
                resp.summary = string.Format("Retrieved {0} log entries (WARNING: logCompleteness={1:P0} due to shipper drops). Sample: {2}",
                    logs.Count, completeness, logs[0]["message"]);
            }
            else
            {
                resp.summary = string.Format("Retrieved {0} log entries (100% coverage). Key log: [{1}] {2}",
                    logs.Count, logs[0]["service"], logs[0]["message"]);
            }
        }

        private void HandleChangeOpsQuery(string op, string nodeId, string query, ToolExecutionResponse resp)
        {
            List<Dictionary<string, object>> changes = new List<Dictionary<string, object>>();

            if (_activeScenarioId == "scn_schema_drift")
            {
                changes.Add(ChangeEntry("PR #4821", "08:54:00Z (-11m before alert)", "checkout-service", "payments-team", "Refactor discount_cents from integer to DiscountObject {amount, currency} in order_created event", "HIGH_RISK_CONTRACT_CHANGE"));
                changes.Add(ChangeEntry("PR #4809", "Yesterday", "bi-frontend", "analytics-ui", "Update dashboard currency tooltip formatting", "LOW"));
            }
            else if (_activeScenarioId == "scn_hotkey_skew")
            {
                changes.Add(ChangeEntry("SEC-882", "09:01:00Z (-5m before alert)", "clickstream_edge", "traffic-anomaly", "External bot/crawler burst (AS14061) sending 74k ev/s with missing tenant_id", "EXTERNAL_TRAFFIC_SPIKE"));
                changes.Add(ChangeEntry("PR #4790", "4 days ago", "ml_fraud_feature_store", "ml-platform", "Routine model threshold bump 0.72 -> 0.74", "UNRELATED_AGE"));
            }
            else if (_activeScenarioId == "scn_late_partition")
            {
                changes.Add(ChangeEntry("PR #4798", "2 days ago", "dbt_core_marts", "analytics-eng", "Disable warn_if_missing_source on fct_shipping_costs to unblock holiday test run", "CONFIG_SAFETY_DISABLED"));
                changes.Add(ChangeEntry("EXT-429", "04:00:00Z (-2h15m before alert)", "erp_sftp_sync", "external-erp", "Partner ERP gateway enforced strict 429 rate limit during maintenance window", "UPSTREAM_DEPENDENCY_FAILURE"));
            }
            else if (_activeScenarioId == "scn_replica_lock")
            {
                changes.Add(ChangeEntry("JOB-771", "08:58:00Z (-6m before alert)", "pg_orders_primary", "finance-bi-adhoc", "Scheduled quarterly unindexed export scan launched on read-replica using analytics_adhoc pool (85 threads)", "RESOURCE_CONTENTION"));
                changes.Add(ChangeEntry("PR #4815", "Yesterday", "inventory_sync_svc", "supply-team", "Set fixed 200ms retry interval without exponential backoff on DB timeout", "RETRY_AMPLIFIER"));
            }
            else if (_activeScenarioId == "scn_partial_evidence")
            {
                changes.Add(ChangeEntry("CFG-209", "08:49:00Z (-6m before alert)", "clickstream_edge", "infra-ops", "Increase collector batch_max_bytes from 1MB to 8MB in eu-west", "CONFOUNDING_CONFIG_CHANGE"));
                changes.Add(ChangeEntry("NET-014", "08:50:00Z (-5m before alert)", "clickstream_edge", "cloud-net", "Elevated eu-west NAT/TLS gateway latency reported by cloud provider status", "EXTERNAL_NETWORK_SIGNAL"));
            }
            else if (_activeScenarioId == "custom_fault")
            {
                changes.Add(ChangeEntry("SIM-999", "09:03:00Z (-5m)", _customTargetNodeId ?? "platform", "fault-injector", string.Format("Custom fault '{0}' injected on {1}{2}", _customFaultType, _customTargetNodeId, string.IsNullOrEmpty(_customNote) ? "" : " (" + _customNote + ")"), "INJECTED_FAULT"));
            }
            else if (_activeScenarioId == "custom_signal" && _customSignal != null)
            {
                changes.Add(ChangeEntry("SIG-CUSTOM", "0m (Onset)", _customSignal.sourceNodeId, "operator-signal",
                    string.Format("No upstream code/schema change preceded '{0}' on {1}; localized symptom reported.", _customSignal.title, _customSignal.sourceNodeId), "CUSTOM_SIGNAL_EVENT"));
            }
            else
            {
                changes.Add(ChangeEntry("PR #4810", "Yesterday", "docs", "platform", "Update runbook markdown", "LOW"));
            }

            resp.data["changes"] = changes;
            resp.rowCount = changes.Count;
            resp.summary = string.Format("Found {0} recent change/event records. Top suspect: [{1}] on {2} ({3}): {4}",
                changes.Count, changes[0]["changeId"], changes[0]["nodeId"], changes[0]["timestamp"], changes[0]["summary"]);
        }

        private static Dictionary<string, object> LogEntry(string ts, string svc, string lvl, string msg)
        {
            Dictionary<string, object> d = new Dictionary<string, object>();
            d["timestamp"] = ts;
            d["service"] = svc;
            d["level"] = lvl;
            d["message"] = msg;
            return d;
        }

        private static Dictionary<string, object> ChangeEntry(string id, string ts, string nodeId, string actor, string summary, string risk)
        {
            Dictionary<string, object> d = new Dictionary<string, object>();
            d["changeId"] = id;
            d["timestamp"] = ts;
            d["nodeId"] = nodeId;
            d["actor"] = actor;
            d["summary"] = summary;
            d["riskTag"] = risk;
            return d;
        }

        private List<string> WalkUpstream(string startId)
        {
            List<string> result = new List<string>();
            Queue<string> q = new Queue<string>();
            HashSet<string> seen = new HashSet<string>();
            seen.Add(startId);
            foreach (string u in _nodes[startId].upstreamIds) q.Enqueue(u);
            while (q.Count > 0)
            {
                string cur = q.Dequeue();
                if (!seen.Add(cur)) continue;
                result.Add(cur);
                foreach (string u in _nodes[cur].upstreamIds) q.Enqueue(u);
            }
            return result;
        }

        private List<string> WalkDownstream(string startId)
        {
            List<string> result = new List<string>();
            Queue<string> q = new Queue<string>();
            HashSet<string> seen = new HashSet<string>();
            seen.Add(startId);
            foreach (string d in _nodes[startId].downstreamIds) q.Enqueue(d);
            while (q.Count > 0)
            {
                string cur = q.Dequeue();
                if (!seen.Add(cur)) continue;
                result.Add(cur);
                foreach (string d in _nodes[cur].downstreamIds) q.Enqueue(d);
            }
            return result;
        }
    }

    /// <summary>
    /// Capability-isolated Read-Only Gateway. The AgenticRcaEngine holds ONLY this gateway, never LivePlatformTwin.
    /// Every request is verified by ReadOnlyPolicyGuard and logged to the immutable SHA-256 hash-chained audit ledger.
    /// </summary>
    public class ReadOnlyToolGateway
    {
        private readonly LivePlatformTwin _twin;
        private readonly ReadOnlyPolicyGuard _guard;

        public ReadOnlyToolGateway(LivePlatformTwin twin, ReadOnlyPolicyGuard guard)
        {
            _twin = twin;
            _guard = guard;
        }

        public ToolExecutionResponse Execute(ReadOnlyToolRequest req)
        {
            Stopwatch sw = Stopwatch.StartNew();
            if (req != null && string.IsNullOrWhiteSpace(req.callId))
            {
                req.callId = "RO-" + Guid.NewGuid().ToString("N").Substring(0, 8).ToUpperInvariant();
            }

            ReadOnlyPolicyResult policy = _guard.EvaluateRequest(req);
            if (!policy.allowed)
            {
                sw.Stop();
                _guard.RecordAudit(req, policy, 0, (int)sw.ElapsedMilliseconds);
                ToolExecutionResponse denied = new ToolExecutionResponse();
                denied.callId = req != null ? req.callId : "INVALID";
                denied.ok = false;
                denied.policy = policy;
                denied.summary = string.Format("BLOCKED [{0}]: {1}", policy.violationCode, policy.decisionReason);
                denied.rowCount = 0;
                return denied;
            }

            ToolExecutionResponse okResp = _twin.ExecuteReadOnlyQueryInternal(req, policy);
            sw.Stop();
            _guard.RecordAudit(req, policy, okResp.rowCount, Math.Max(1, (int)sw.ElapsedMilliseconds));
            return okResp;
        }
    }
}
