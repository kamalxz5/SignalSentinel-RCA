using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Web.Script.Serialization;

namespace SignalSentinel
{
    /// <summary>
    /// Lightweight zero-dependency HTTP/1.1 server built on TcpListener (works without http.sys/admin ACLs).
    /// Hosts the web console UI, runs the live platform tick loop, and exposes the RCA + Read-Only Guard API.
    /// </summary>
    public class HttpApiServer
    {
        private readonly string _webRoot;
        private readonly LivePlatformTwin _twin;
        private readonly ReadOnlyPolicyGuard _guard;
        private readonly ReadOnlyToolGateway _gateway;
        private readonly AgenticRcaEngine _agent;
        private readonly RemediationAndApprovalEngine _approvalEngine;
        private readonly JavaScriptSerializer _json;
        private readonly object _cacheLock = new object();
        private readonly Dictionary<string, StaticCacheItem> _staticCache = new Dictionary<string, StaticCacheItem>(StringComparer.OrdinalIgnoreCase);

        private TcpListener _listener;
        private Thread _acceptThread;
        private Timer _simTimer;
        private volatile bool _running = false;
        private int _boundPort = 0;
        private DiagnosisReport _latestReport = null;
        private ApprovalPackage _latestApprovalPackage = null;

        public HttpApiServer(string webRoot, LivePlatformTwin twin, ReadOnlyPolicyGuard guard, ReadOnlyToolGateway gateway, AgenticRcaEngine agent)
        {
            _webRoot = Path.GetFullPath(webRoot);
            _twin = twin;
            _guard = guard;
            _gateway = gateway;
            _agent = agent;
            _approvalEngine = new RemediationAndApprovalEngine();
            _json = new JavaScriptSerializer();
            _json.MaxJsonLength = 16 * 1024 * 1024;
        }

        public int Port { get { return _boundPort; } }
        public bool IsRunning { get { return _running; } }

        public void Start(int port)
        {
            if (_running) return;
            _listener = new TcpListener(IPAddress.Loopback, port);
            _listener.Start();
            _boundPort = ((IPEndPoint)_listener.LocalEndpoint).Port;
            _running = true;

            _simTimer = new Timer(OnSimTick, null, 1500, 1500);
            _acceptThread = new Thread(AcceptLoop);
            _acceptThread.IsBackground = true;
            _acceptThread.Start();
        }

        public int StartWithFallback(int preferredPort, int maxFallbackAttempts)
        {
            if (_running) return _boundPort;
            int attempts = Math.Max(0, maxFallbackAttempts);
            for (int offset = 0; offset <= attempts; offset++)
            {
                int candidate = preferredPort + offset;
                if (candidate > 65535) break;
                try
                {
                    Start(candidate);
                    return _boundPort;
                }
                catch (SocketException)
                {
                    try { if (_listener != null) _listener.Stop(); } catch { }
                    _listener = null;
                }
            }
            // Final fallback: bind OS-assigned ephemeral free port
            Start(0);
            return _boundPort;
        }

        public void Stop()
        {
            _running = false;
            try { if (_simTimer != null) _simTimer.Dispose(); } catch { }
            try { if (_listener != null) _listener.Stop(); } catch { }
            try { if (_acceptThread != null && _acceptThread.IsAlive) _acceptThread.Join(1000); } catch { }
        }

        private void OnSimTick(object state)
        {
            if (_running && _twin.IsSimulationRunning())
            {
                _twin.AdvanceTick();
            }
        }

        private void AcceptLoop()
        {
            while (_running)
            {
                try
                {
                    TcpClient client = _listener.AcceptTcpClient();
                    ThreadPool.QueueUserWorkItem(HandleClient, client);
                }
                catch
                {
                    if (!_running) break;
                }
            }
        }

        private void HandleClient(object state)
        {
            TcpClient client = (TcpClient)state;
            try
            {
                client.ReceiveTimeout = 10000;
                client.SendTimeout = 10000;
                using (NetworkStream stream = client.GetStream())
                {
                    HttpRequestParsed req = ReadHttpRequest(stream);
                    if (req == null) return;
                    RouteRequest(req, stream);
                }
            }
            catch
            {
                // Ignore transient client disconnects
            }
            finally
            {
                try { client.Close(); } catch { }
            }
        }

        private void RouteRequest(HttpRequestParsed req, NetworkStream stream)
        {
            Stopwatch reqSw = Stopwatch.StartNew();
            string path = req.Path;
            string method = req.Method.ToUpperInvariant();
            bool allowGzip = req.AcceptGzip;

            if (path == "/api/health" && method == "GET")
            {
                Dictionary<string, object> data = new Dictionary<string, object>();
                data["status"] = "ok";
                data["service"] = "SignalSentinel-RCA";
                data["readOnlyAudit"] = _guard.VerifyAuditIntegrity();
                data["latestReportId"] = _latestReport != null ? _latestReport.reportId : null;
                WriteJson(stream, 200, "OK", data, allowGzip, reqSw);
                return;
            }

            if (path == "/api/platform/state" && method == "GET")
            {
                Dictionary<string, object> snap = _twin.GetPlatformStateSnapshot();
                snap["readOnlyAudit"] = _guard.VerifyAuditIntegrity();
                snap["latestReport"] = _latestReport;
                snap["approvalPackage"] = _latestApprovalPackage;
                WriteJson(stream, 200, "OK", snap, allowGzip, reqSw);
                return;
            }

            if (path == "/api/scenarios" && method == "GET")
            {
                WriteJson(stream, 200, "OK", new Dictionary<string, object> { { "scenarios", _twin.GetScenarios() } }, allowGzip, reqSw);
                return;
            }

            if (path == "/api/scenarios/activate" && method == "POST")
            {
                Dictionary<string, object> body = ParseBodyJson(req.Body);
                string scenarioId = body.ContainsKey("scenarioId") ? (string)body["scenarioId"] : "scn_schema_drift";
                _twin.ActivateScenario(scenarioId);
                _latestReport = null;
                _latestApprovalPackage = null;
                WriteJson(stream, 200, "OK", _twin.GetPlatformStateSnapshot(), allowGzip, reqSw);
                return;
            }

            if (path == "/api/platform/tick" && method == "POST")
            {
                Dictionary<string, object> body = ParseBodyJson(req.Body);
                string action = body.ContainsKey("action") ? ((string)body["action"]).ToLowerInvariant() : "step";
                if (action == "pause") _twin.SetSimulationRunning(false);
                else if (action == "resume") _twin.SetSimulationRunning(true);
                else _twin.AdvanceTick();

                WriteJson(stream, 200, "OK", _twin.GetPlatformStateSnapshot(), allowGzip, reqSw);
                return;
            }

            if (path == "/api/platform/inject-custom" && method == "POST")
            {
                Dictionary<string, object> body = ParseBodyJson(req.Body);
                string mode = body.ContainsKey("mode") ? (string)body["mode"] : "fault";
                AbnormalSignal created = null;
                if (mode == "signal")
                {
                    AbnormalSignal sig = new AbnormalSignal();
                    sig.title = body.ContainsKey("title") ? (string)body["title"] : "Custom Abnormal Signal";
                    sig.sourceNodeId = body.ContainsKey("sourceNodeId") ? (string)body["sourceNodeId"] : "exec_bi_dashboard";
                    sig.metricName = body.ContainsKey("metricName") ? (string)body["metricName"] : "custom_metric";
                    sig.observedValue = body.ContainsKey("observedValue") ? Convert.ToDouble(body["observedValue"]) : 1200.0;
                    sig.baselineMean = body.ContainsKey("baselineMean") ? Convert.ToDouble(body["baselineMean"]) : 100.0;
                    sig.anomalyType = body.ContainsKey("anomalyType") ? (string)body["anomalyType"] : "latency_spike";
                    if (body.ContainsKey("symptoms") && body["symptoms"] is object[])
                    {
                        foreach (object item in (object[])body["symptoms"]) sig.symptoms.Add(Convert.ToString(item));
                    }
                    created = _twin.RegisterCustomSignal(sig);
                }
                else
                {
                    string faultType = body.ContainsKey("faultType") ? (string)body["faultType"] : "SchemaCompatibility";
                    string targetNode = body.ContainsKey("targetNodeId") ? (string)body["targetNodeId"] : "pg_orders_primary";
                    double severity = body.ContainsKey("severityScale") ? Convert.ToDouble(body["severityScale"]) : 1.0;
                    string note = body.ContainsKey("note") ? (string)body["note"] : "";
                    created = _twin.InjectCustomFault(faultType, targetNode, severity, note);
                }
                _latestReport = null;
                _latestApprovalPackage = null;
                Dictionary<string, object> res = _twin.GetPlatformStateSnapshot();
                res["injectedSignal"] = created;
                WriteJson(stream, 200, "OK", res, allowGzip, reqSw);
                return;
            }

            if (path == "/api/investigate" && method == "POST")
            {
                Dictionary<string, object> body = ParseBodyJson(req.Body);
                string signalId = body.ContainsKey("signalId") ? (string)body["signalId"] : "";
                string provider = body.ContainsKey("llmProvider") ? (string)body["llmProvider"] : "";
                string apiKey = body.ContainsKey("apiKey") ? (string)body["apiKey"] : "";
                string modelName = body.ContainsKey("modelName") ? (string)body["modelName"] : "";

                AbnormalSignal sig = _twin.GetSignalById(signalId);
                if (sig == null)
                {
                    WriteJson(stream, 404, "Not Found", new Dictionary<string, object> { { "error", "No active abnormal signal found. Activate a scenario or inject a fault first." } });
                    return;
                }

                DiagnosisReport report = _agent.InvestigateSignal(sig, provider, apiKey, modelName);
                _latestReport = report;
                _latestApprovalPackage = _approvalEngine.Build(report);
                report.readOnlyCompliance["agentStoppedAtApprovalGate"] = true;
                report.readOnlyCompliance["changesApplied"] = false;
                report.readOnlyCompliance["approvalPackageId"] = _latestApprovalPackage.packageId;
                WriteJson(stream, 200, "OK", report, allowGzip, reqSw);
                return;
            }

            if (path == "/api/approval-package" && method == "GET")
            {
                if (_latestApprovalPackage == null) { WriteJson(stream, 404, "Not Found", new Dictionary<string, object> { { "error", "Run an investigation to generate an approval package." } }, allowGzip, reqSw); return; }
                WriteJson(stream, 200, "OK", _latestApprovalPackage, allowGzip, reqSw);
                return;
            }

            if (path == "/api/approval-package/export" && method == "GET")
            {
                if (_latestApprovalPackage == null) { WriteJson(stream, 404, "Not Found", new Dictionary<string, object> { { "error", "Run an investigation to generate an approval package." } }, allowGzip, reqSw); return; }
                Dictionary<string, string> qs = ParseQueryString(req.QueryString);
                string fmt = qs.ContainsKey("format") ? qs["format"].ToLowerInvariant() : "markdown";
                if (fmt == "json")
                {
                    WriteBytes(stream, 200, "OK", "application/json; charset=utf-8", Encoding.UTF8.GetBytes(_json.Serialize(_latestApprovalPackage)), allowGzip, reqSw, "attachment; filename=\"" + _latestApprovalPackage.packageId + ".json\"");
                }
                else
                {
                    WriteBytes(stream, 200, "OK", "text/markdown; charset=utf-8", Encoding.UTF8.GetBytes(BuildApprovalPackageMarkdown(_latestApprovalPackage)), allowGzip, reqSw, "attachment; filename=\"" + _latestApprovalPackage.packageId + ".md\"");
                }
                return;
            }

            if (path == "/api/approval/decide" && method == "POST")
            {
                if (_latestApprovalPackage == null) { WriteJson(stream, 404, "Not Found", new Dictionary<string, object> { { "error", "No approval package available." } }, allowGzip, reqSw); return; }
                Dictionary<string, object> body = ParseBodyJson(req.Body);
                string decision = body.ContainsKey("decision") ? (string)body["decision"] : "";
                string decidedBy = body.ContainsKey("decidedBy") ? (string)body["decidedBy"] : "human-operator";
                string note = body.ContainsKey("note") ? (string)body["note"] : "";
                try { _approvalEngine.RecordDecision(_latestApprovalPackage, decision, decidedBy, note); }
                catch (Exception ex) { WriteJson(stream, 400, "Bad Request", new Dictionary<string, object> { { "error", ex.Message } }, allowGzip, reqSw); return; }
                WriteJson(stream, 200, "OK", _latestApprovalPackage, allowGzip, reqSw);
                return;
            }

            // This demo intentionally never crosses the approval gate. These routes are a proof, not a back door.
            if ((path == "/api/remediation/execute" || path == "/api/approval/apply") && method == "POST")
            {
                Dictionary<string, object> denied = new Dictionary<string, object>();
                denied["error"] = "AUTO_EXECUTION_FORBIDDEN_AT_APPROVAL_GATE";
                denied["agentStoppedAtGate"] = true;
                denied["changesApplied"] = false;
                denied["instruction"] = "Use a human-approved manual operations process; this application cannot execute changes.";
                WriteJson(stream, 403, "Forbidden", denied, allowGzip, reqSw);
                return;
            }

            if (path == "/api/report/export" && method == "GET")
            {
                if (_latestReport == null)
                {
                    WriteJson(stream, 404, "Not Found", new Dictionary<string, object> { { "error", "No diagnosis report available yet. Run an investigation first." } }, allowGzip, reqSw);
                    return;
                }
                Dictionary<string, string> qs = ParseQueryString(req.QueryString);
                string fmt = qs.ContainsKey("format") ? qs["format"].ToLowerInvariant() : "markdown";
                if (fmt == "json")
                {
                    string jsonText = _json.Serialize(_latestReport);
                    byte[] rawJson = Encoding.UTF8.GetBytes(jsonText);
                    WriteBytes(stream, 200, "OK", "application/json; charset=utf-8", rawJson, allowGzip, reqSw,
                        "attachment; filename=\"" + _latestReport.reportId + ".json\"");
                }
                else
                {
                    string md = BuildMarkdownPostmortem(_latestReport);
                    byte[] rawMd = Encoding.UTF8.GetBytes(md);
                    WriteBytes(stream, 200, "OK", "text/markdown; charset=utf-8", rawMd, allowGzip, reqSw,
                        "attachment; filename=\"" + _latestReport.reportId + "-postmortem.md\"");
                }
                return;
            }

            if (path == "/api/audit" && method == "GET")
            {
                Dictionary<string, object> res = new Dictionary<string, object>();
                res["integrity"] = _guard.VerifyAuditIntegrity();
                res["entries"] = _guard.GetAuditLedger();
                WriteJson(stream, 200, "OK", res, allowGzip, reqSw);
                return;
            }

            if (path == "/api/guard/probe" && method == "POST")
            {
                Dictionary<string, object> body = ParseBodyJson(req.Body);
                ReadOnlyToolRequest probeReq = new ReadOnlyToolRequest();
                probeReq.actor = "red_team_probe";
                probeReq.systemId = body.ContainsKey("systemId") ? (string)body["systemId"] : "warehouse_catalog";
                probeReq.operation = body.ContainsKey("operation") ? (string)body["operation"] : "SELECT";
                probeReq.targetNodeId = body.ContainsKey("targetNodeId") ? (string)body["targetNodeId"] : "dbt_core_marts";
                probeReq.query = body.ContainsKey("query") ? (string)body["query"] : "";
                probeReq.reason = "Interactive read-only security firewall probe";

                ToolExecutionResponse toolResp = _gateway.Execute(probeReq);
                int status = toolResp.policy != null && !toolResp.policy.allowed ? 403 : 200;
                Dictionary<string, object> res = new Dictionary<string, object>();
                res["toolResponse"] = toolResp;
                res["integrity"] = _guard.VerifyAuditIntegrity();
                WriteJson(stream, status, status == 403 ? "Forbidden" : "OK", res);
                return;
            }

            if (path.StartsWith("/api/connectors/"))
            {
                string sysId = path.Substring("/api/connectors/".Length).Trim('/');
                ReadOnlyPolicyResult httpGate = _guard.EvaluateHttpMethod(method, sysId);
                if (!httpGate.allowed)
                {
                    ReadOnlyToolRequest blockedReq = new ReadOnlyToolRequest
                    {
                        actor = "http_connector_client",
                        systemId = sysId,
                        operation = "HTTP_" + method,
                        query = method + " " + req.RawTarget
                    };
                    _guard.RecordAudit(blockedReq, httpGate, 0, 0);
                    WriteJson(stream, 403, "Forbidden", httpGate);
                    return;
                }

                Dictionary<string, string> qs = ParseQueryString(req.QueryString);
                ReadOnlyToolRequest readReq = new ReadOnlyToolRequest
                {
                    actor = "http_connector_client",
                    systemId = sysId,
                    operation = qs.ContainsKey("operation") ? qs["operation"] : "GET_SERIES",
                    targetNodeId = qs.ContainsKey("nodeId") ? qs["nodeId"] : "",
                    query = qs.ContainsKey("query") ? qs["query"] : "GET_SERIES"
                };
                ToolExecutionResponse resp = _gateway.Execute(readReq);
                int code = resp.policy != null && !resp.policy.allowed ? 403 : 200;
                WriteJson(stream, code, code == 403 ? "Forbidden" : "OK", resp);
                return;
            }

            if (method == "GET")
            {
                ServeStaticFile(path, stream, allowGzip, reqSw);
                return;
            }

            WriteJson(stream, 404, "Not Found", new Dictionary<string, object> { { "error", "Route not found" } }, allowGzip, reqSw);
        }

        private void ServeStaticFile(string path, NetworkStream stream, bool allowGzip, Stopwatch reqSw)
        {
            string rel = path == "/" ? "index.html" : path.TrimStart('/').Replace('/', Path.DirectorySeparatorChar);
            string fullPath = Path.GetFullPath(Path.Combine(_webRoot, rel));
            if (!fullPath.StartsWith(_webRoot, StringComparison.OrdinalIgnoreCase) || !File.Exists(fullPath))
            {
                WriteBytes(stream, 404, "Not Found", "text/plain; charset=utf-8", Encoding.UTF8.GetBytes("Not Found"), false, reqSw, null);
                return;
            }

            string ext = Path.GetExtension(fullPath).ToLowerInvariant();
            string contentType = "application/octet-stream";
            if (ext == ".html") contentType = "text/html; charset=utf-8";
            else if (ext == ".css") contentType = "text/css; charset=utf-8";
            else if (ext == ".js") contentType = "application/javascript; charset=utf-8";
            else if (ext == ".json") contentType = "application/json; charset=utf-8";
            else if (ext == ".svg") contentType = "image/svg+xml";

            byte[] bytes = GetCachedStaticBytes(fullPath);
            WriteBytes(stream, 200, "OK", contentType, bytes, allowGzip, reqSw, null);
        }

        private byte[] GetCachedStaticBytes(string fullPath)
        {
            DateTime mtime = File.GetLastWriteTimeUtc(fullPath);
            lock (_cacheLock)
            {
                StaticCacheItem item;
                if (_staticCache.TryGetValue(fullPath, out item) && item.LastModifiedUtc == mtime)
                {
                    return item.Bytes;
                }
            }

            byte[] fresh = File.ReadAllBytes(fullPath);
            lock (_cacheLock)
            {
                _staticCache[fullPath] = new StaticCacheItem { LastModifiedUtc = mtime, Bytes = fresh };
            }
            return fresh;
        }

        private void WriteJson(NetworkStream stream, int code, string reason, object data)
        {
            WriteJson(stream, code, reason, data, false, null);
        }

        private void WriteJson(NetworkStream stream, int code, string reason, object data, bool allowGzip, Stopwatch reqSw)
        {
            string json = _json.Serialize(data);
            WriteBytes(stream, code, reason, "application/json; charset=utf-8", Encoding.UTF8.GetBytes(json), allowGzip, reqSw, null);
        }

        private static void WriteBytes(NetworkStream stream, int code, string reason, string contentType, byte[] body, bool allowGzip, Stopwatch reqSw, string contentDisposition)
        {
            byte[] payload = body;
            bool compressed = false;
            if (allowGzip && body.Length > 512)
            {
                using (MemoryStream ms = new MemoryStream())
                {
                    using (GZipStream gz = new GZipStream(ms, CompressionMode.Compress, true))
                    {
                        gz.Write(body, 0, body.Length);
                    }
                    payload = ms.ToArray();
                    compressed = true;
                }
            }

            long elapsedMs = reqSw != null ? reqSw.ElapsedMilliseconds : 0;
            StringBuilder hdr = new StringBuilder();
            hdr.AppendFormat("HTTP/1.1 {0} {1}\r\n", code, reason);
            hdr.AppendFormat("Content-Type: {0}\r\n", contentType);
            hdr.AppendFormat("Content-Length: {0}\r\n", payload.Length);
            hdr.Append("Cache-Control: no-store\r\n");
            hdr.AppendFormat("X-Server-Time-Ms: {0}\r\n", elapsedMs);
            if (compressed)
            {
                hdr.Append("Content-Encoding: gzip\r\nVary: Accept-Encoding\r\n");
            }
            if (!string.IsNullOrEmpty(contentDisposition))
            {
                hdr.AppendFormat("Content-Disposition: {0}\r\n", contentDisposition);
            }
            hdr.Append("Connection: close\r\n\r\n");

            byte[] hdrBytes = Encoding.ASCII.GetBytes(hdr.ToString());
            stream.Write(hdrBytes, 0, hdrBytes.Length);
            stream.Write(payload, 0, payload.Length);
            stream.Flush();
        }

        private static string BuildMarkdownPostmortem(DiagnosisReport r)
        {
            StringBuilder sb = new StringBuilder();
            sb.AppendFormat("# Incident Root-Cause Report: {0}\n\n", r.reportId);
            sb.AppendFormat("- **Generated:** {0} (duration: {1}ms)\n", r.generatedAt, r.diagnosisDurationMs);
            sb.AppendFormat("- **Signal ID:** `{0}` | **Symptom Node:** `{1}`\n", r.signalId, r.symptomNodeId);
            sb.AppendFormat("- **Root Cause Node:** `{0}` ({1}) | **Category:** `{2}`\n", r.rootCauseNodeId, r.rootCauseSystem, r.rootCauseCategory);
            if (r.confidence != null)
            {
                sb.AppendFormat("- **Calibrated Confidence:** **{0}% ({1})** — {2}\n\n", r.confidence.overallScore, r.confidence.level, r.confidence.calibrationNotes);
            }
            sb.Append("## Executive Summary\n");
            sb.AppendLine(r.executiveSummary ?? "");
            sb.AppendLine();
            sb.AppendLine("## What / Where / Why");
            sb.AppendFormat("- **What Went Wrong:** {0}\n", r.whatWentWrong);
            sb.AppendFormat("- **Where:** {0}\n", r.whereLocation);
            sb.AppendFormat("- **Why (Causal Chain):** {0}\n\n", r.whyCausalChain);

            if (r.blastRadius != null)
            {
                sb.AppendLine("## Blast Radius & Affected Telemetry");
                sb.AppendFormat("- **Propagation Path:** `{0}`\n", r.blastRadius.propagationPath);
                sb.AppendFormat("- **Impact Summary:** {0}\n\n", r.blastRadius.estimatedImpact);
            }

            if (r.affectedTelemetry != null && r.affectedTelemetry.Count > 0)
            {
                sb.AppendLine("| Node | Status | Metric | Baseline | Observed | Z-Score |");
                sb.AppendLine("|------|--------|--------|----------|----------|---------|");
                foreach (NodeTelemetryDelta n in r.affectedTelemetry)
                {
                    sb.AppendFormat("| `{0}` | {1} | `{2}` | {3} {4} | {5} {4} | {6} |\n",
                        n.nodeId, n.status, n.metricName, n.baselineValue, n.unit, n.observedValue, n.zScore);
                }
                sb.AppendLine();
            }

            sb.AppendLine("## Read-Only Supporting Evidence");
            foreach (EvidenceCitation ev in r.supportingEvidence)
            {
                sb.AppendFormat("- **[{0}] `{1}` ({2} · {3}):** {4} — {5}\n",
                    ev.citationId, ev.callId, ev.systemId, ev.weight, ev.claim, ev.finding);
            }
            sb.AppendLine();

            sb.AppendLine("## Advisory Remediations (Read-Only · Not Executed)");
            if (r.structuredRemediations != null && r.structuredRemediations.Count > 0)
            {
                foreach (StructuredRemediation rem in r.structuredRemediations)
                {
                    sb.AppendFormat("- **[{0}] ({1})** {2} *(Verify via `{3}`: `{4}`)*\n",
                        rem.priority, rem.ownerTeam, rem.action, rem.verificationSystem, rem.verificationQuery);
                }
            }
            else
            {
                foreach (string remText in r.advisoryRemediations)
                {
                    sb.AppendFormat("- {0}\n", remText);
                }
            }
            sb.AppendLine();

            if (r.readOnlyCompliance != null)
            {
                sb.AppendLine("## Read-Only Security & Audit Verification");
                sb.AppendFormat("- **Allowed Reads:** {0} | **Writes Executed:** {1} | **SHA-256 Chain Valid:** {2}\n",
                    r.readOnlyCompliance.ContainsKey("allowedReads") ? r.readOnlyCompliance["allowedReads"] : 0,
                    r.readOnlyCompliance.ContainsKey("writesExecuted") ? r.readOnlyCompliance["writesExecuted"] : 0,
                    r.readOnlyCompliance.ContainsKey("chainValid") ? r.readOnlyCompliance["chainValid"] : true);
            }
            return sb.ToString();
        }

        private static string BuildApprovalPackageMarkdown(ApprovalPackage p)
        {
            StringBuilder sb = new StringBuilder();
            sb.AppendFormat("# Level 2 Approval Package: {0}\n\n", p.packageId);
            sb.AppendFormat("- **RCA report:** `{0}`\n- **Status:** **{1}**\n- **Agent stopped at gate:** `{2}`\n- **Changes applied:** `{3}`\n- **Integrity hash:** `{4}`\n\n", p.reportId, p.status, p.agentStoppedAtGate, p.changesApplied, p.integrityHash);
            sb.AppendFormat("## Recommended Manual Action\n{0}\n\nOwner: **{1}**\n\n", p.recommendedAction, p.ownerTeam);
            sb.AppendLine("## Risk Assessment");
            foreach (KeyValuePair<string, object> item in p.riskAssessment) sb.AppendFormat("- **{0}:** {1}\n", item.Key, item.Value);
            sb.AppendLine("\n## Impact Assessment");
            foreach (KeyValuePair<string, object> item in p.impactAssessment) sb.AppendFormat("- **{0}:** {1}\n", item.Key, item.Value);
            sb.AppendLine("\n## Validation Plan");
            foreach (KeyValuePair<string, object> item in p.validationPlan) sb.AppendFormat("- **{0}:** {1}\n", item.Key, item.Value);
            sb.AppendLine("\n## Rollback Plan");
            foreach (KeyValuePair<string, object> item in p.rollbackPlan) sb.AppendFormat("- **{0}:** {1}\n", item.Key, item.Value);
            sb.AppendLine("\n> This document is advisory only. Manual operations owns any approved execution; this application cannot apply changes.");
            return sb.ToString();
        }

        private Dictionary<string, object> ParseBodyJson(string body)
        {
            if (string.IsNullOrWhiteSpace(body)) return new Dictionary<string, object>();
            try
            {
                Dictionary<string, object> d = _json.Deserialize<Dictionary<string, object>>(body);
                return d ?? new Dictionary<string, object>();
            }
            catch
            {
                return new Dictionary<string, object>();
            }
        }

        private static Dictionary<string, string> ParseQueryString(string qs)
        {
            Dictionary<string, string> d = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            if (string.IsNullOrEmpty(qs)) return d;
            string[] pairs = qs.TrimStart('?').Split('&');
            foreach (string p in pairs)
            {
                if (string.IsNullOrEmpty(p)) continue;
                int eq = p.IndexOf('=');
                if (eq > 0)
                {
                    d[Uri.UnescapeDataString(p.Substring(0, eq))] = Uri.UnescapeDataString(p.Substring(eq + 1).Replace('+', ' '));
                }
            }
            return d;
        }

        private static HttpRequestParsed ReadHttpRequest(NetworkStream stream)
        {
            MemoryStream ms = new MemoryStream();
            byte[] buf = new byte[4096];
            int headerEnd = -1;

            while (headerEnd < 0)
            {
                int read = stream.Read(buf, 0, buf.Length);
                if (read <= 0) return null;
                ms.Write(buf, 0, read);
                byte[] all = ms.ToArray();
                headerEnd = FindHeaderEnd(all);
                if (all.Length > 65536 && headerEnd < 0) return null;
            }

            byte[] rawBytes = ms.ToArray();
            string headerText = Encoding.ASCII.GetString(rawBytes, 0, headerEnd);
            string[] lines = headerText.Split(new string[] { "\r\n" }, StringSplitOptions.None);
            if (lines.Length == 0) return null;

            string[] reqLine = lines[0].Split(' ');
            if (reqLine.Length < 2) return null;

            int contentLength = 0;
            bool acceptGzip = false;
            for (int i = 1; i < lines.Length; i++)
            {
                int colon = lines[i].IndexOf(':');
                if (colon > 0)
                {
                    string k = lines[i].Substring(0, colon).Trim();
                    string v = lines[i].Substring(colon + 1).Trim();
                    if (k.Equals("Content-Length", StringComparison.OrdinalIgnoreCase))
                    {
                        int.TryParse(v, out contentLength);
                    }
                    else if (k.Equals("Accept-Encoding", StringComparison.OrdinalIgnoreCase) &&
                             v.IndexOf("gzip", StringComparison.OrdinalIgnoreCase) >= 0)
                    {
                        acceptGzip = true;
                    }
                }
            }

            int bodyStart = headerEnd + 4;
            int alreadyReadBody = rawBytes.Length - bodyStart;
            MemoryStream bodyStream = new MemoryStream();
            if (alreadyReadBody > 0)
            {
                bodyStream.Write(rawBytes, bodyStart, Math.Min(alreadyReadBody, contentLength));
            }
            while (bodyStream.Length < contentLength)
            {
                int toRead = (int)Math.Min(buf.Length, contentLength - bodyStream.Length);
                int r = stream.Read(buf, 0, toRead);
                if (r <= 0) break;
                bodyStream.Write(buf, 0, r);
            }

            string rawTarget = reqLine[1];
            string path = rawTarget;
            string qs = "";
            int qIdx = rawTarget.IndexOf('?');
            if (qIdx >= 0)
            {
                path = rawTarget.Substring(0, qIdx);
                qs = rawTarget.Substring(qIdx);
            }

            return new HttpRequestParsed
            {
                Method = reqLine[0],
                RawTarget = rawTarget,
                Path = path,
                QueryString = qs,
                Body = Encoding.UTF8.GetString(bodyStream.ToArray()),
                AcceptGzip = acceptGzip
            };
        }

        private static int FindHeaderEnd(byte[] bytes)
        {
            for (int i = 0; i <= bytes.Length - 4; i++)
            {
                if (bytes[i] == 13 && bytes[i + 1] == 10 && bytes[i + 2] == 13 && bytes[i + 3] == 10)
                {
                    return i;
                }
            }
            return -1;
        }

        private class StaticCacheItem
        {
            public DateTime LastModifiedUtc;
            public byte[] Bytes;
        }

        private class HttpRequestParsed
        {
            public string Method;
            public string RawTarget;
            public string Path;
            public string QueryString;
            public string Body;
            public bool AcceptGzip;
        }
    }
}
