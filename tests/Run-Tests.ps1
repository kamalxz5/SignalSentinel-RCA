$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
$WebDir  = Join-Path $RootDir "web"
. (Join-Path (Join-Path $RootDir "scripts") "Load-Engine.ps1")
Import-SignalSentinelEngine -RootDir $RootDir

$script:Passed = 0
$script:Failed = 0

function Assert-True($Cond, $Name) {
    if ($Cond) {
        $script:Passed++
        Write-Host "  [PASS] $Name" -ForegroundColor Green
    } else {
        $script:Failed++
        Write-Host "  [FAIL] $Name" -ForegroundColor Red
    }
}

function Assert-Equal($Actual, $Expected, $Name) {
    if ($Actual -eq $Expected) {
        $script:Passed++
        Write-Host "  [PASS] $Name ($Actual)" -ForegroundColor Green
    } else {
        $script:Failed++
        Write-Host "  [FAIL] $Name - expected '$Expected', got '$Actual'" -ForegroundColor Red
    }
}

Write-Host "`n=== 1. ReadOnlyPolicyGuard Security & Anti-Bypass Tests ===" -ForegroundColor Cyan
$Guard = [SignalSentinel.ReadOnlyPolicyGuard]::new()

$allowedQueries = @(
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT table_name, deleted_count, updated_at FROM catalog_reconciliation_view LIMIT 25" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT * FROM logs WHERE msg LIKE '%DELETE%' LIMIT 10" },
    @{ sys="warehouse_catalog"; op="DESCRIBE"; q="DESCRIBE TABLES pg.orders, wh.stg_orders" },
    @{ sys="metrics_prometheus"; op="GET_SERIES"; q="GET_SERIES metric=kpi_deviation_pct node=exec_bi_dashboard" },
    @{ sys="kafka_cdc"; op="INSPECT_CONSUMER"; q="INSPECT_CONSUMER topics=orders.events.v2" },
    @{ sys="airflow_spark"; op="INSPECT_DAG"; q="INSPECT_DAG jobs=erp_cost_sync" },
    @{ sys="logs_opensearch"; op="TAIL_LOGS"; q="TAIL_LOGS severity='ERROR' LIMIT 50" },
    @{ sys="change_git_ops"; op="LIST_CHANGES"; q="LIST_CHANGES window=72h" }
)
foreach ($aq in $allowedQueries) {
    $req = [SignalSentinel.ReadOnlyToolRequest]@{ systemId=$aq.sys; operation=$aq.op; query=$aq.q; limit=50 }
    $res = $Guard.EvaluateRequest($req)
    Assert-True $res.allowed "Allows valid read-only: $($aq.op) on $($aq.sys)"
}

$blockedQueries = @(
    @{ sys="warehouse_catalog"; op="SELECT"; q="DROP TABLE mart_daily_revenue;" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT * FROM stg_orders; DELETE FROM stg_orders;" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SEL/*x*/ECT 1; /*obf*/ UPD/*a*/ATE orders SET total=0" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="/* harmless */ DELETE FROM orders" },
    @{ sys="warehouse_catalog"; op="DELETE"; q="DELETE FROM orders WHERE id=1" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="INSERT INTO orders VALUES (1,2)" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="TRUNCATE TABLE stg_orders" },
    @{ sys="kafka_cdc"; op="RESTART"; q="RESTART flink_orders_enrich" },
    @{ sys="airflow_spark"; op="TRIGGER"; q="TRIGGER dag=erp_cost_sync" },
    @{ sys="unknown_db"; op="SELECT"; q="SELECT 1" },
    # Advanced Unicode, encoded SQL, nested comment & malformed delimiter bypass probes
    @{ sys="warehouse_catalog"; op="SELECT"; q=("SELECT" + [char]0x00A0 + "1;" + [char]0x3000 + "DELETE FROM orders") },
    @{ sys="warehouse_catalog"; op="SELECT"; q=("DEL" + [char]0x200B + "ETE FROM orders") },
    @{ sys="warehouse_catalog"; op="SELECT"; q=("SEL" + [char]0xFEFF + "ECT 1") },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT 1%3B DELETE FROM orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT %44%52%4F%50 FROM orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT 0x44524F50205441424C45 FROM orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT CHAR(68,82,79,80) FROM orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT \u0044ELETE FROM orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="/* outer /* inner */ still comment */ DROP TABLE orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="DEL/*a/*b*/c*/ETE FROM orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT 1 /* unclosed comment" },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT 'unclosed; DELETE FROM orders" },
    @{ sys="warehouse_catalog"; op="SELECT"; q=("SELECT 1" + [char]0 + "; DROP TABLE x") },
    @{ sys="warehouse_catalog"; op="SELECT"; q="SELECT 1;;" }
)
foreach ($bq in $blockedQueries) {
    $req = [SignalSentinel.ReadOnlyToolRequest]@{ systemId=$bq.sys; operation=$bq.op; query=$bq.q; limit=50 }
    $res = $Guard.EvaluateRequest($req)
    Assert-True (-not $res.allowed -and $res.httpStatus -eq 403) "Blocks forbidden query [$($res.violationCode)]"
}

# Verify valid quoted literals & trailing single semicolon remain permitted
$safeEdgeReq1 = [SignalSentinel.ReadOnlyToolRequest]@{ systemId="warehouse_catalog"; operation="SELECT"; query=("SELECT * FROM logs WHERE note = 'id" + [char]0x200B + "_%' LIMIT 5"); limit=25 }
Assert-True ($Guard.EvaluateRequest($safeEdgeReq1).allowed) "Allows quoted zero-width char inside SQL string literal without false positive"
$safeEdgeReq2 = [SignalSentinel.ReadOnlyToolRequest]@{ systemId="warehouse_catalog"; operation="SELECT"; query="SELECT table_name FROM catalog_reconciliation_view LIMIT 5;"; limit=25 }
Assert-True ($Guard.EvaluateRequest($safeEdgeReq2).allowed) "Allows benign single trailing semicolon on valid SELECT"

# Verify limit clamping, HTTP method gate & audit tamper detection
$limReq = [SignalSentinel.ReadOnlyToolRequest]@{ systemId="warehouse_catalog"; operation="SELECT"; query="SELECT 1"; limit=99999 }
$limRes = $Guard.EvaluateRequest($limReq)
Assert-Equal $limRes.effectiveLimit 500 "Clamps excessive row limit to MaxRowLimit (500)"
Assert-True ($Guard.EvaluateHttpMethod("GET", "kafka_cdc").allowed) "Allows HTTP GET on connector"
Assert-True (-not $Guard.EvaluateHttpMethod("POST", "kafka_cdc").allowed) "Blocks HTTP POST on connector"
Assert-True (-not $Guard.EvaluateHttpMethod("DELETE", "kafka_cdc").allowed) "Blocks HTTP DELETE on connector"

$null = $Guard.RecordAudit($limReq, $limRes, 1, 2)
$tamperLedger = $Guard.GetAuditLedger()
Assert-True ($Guard.VerifyAuditIntegrity()["chainValid"]) "Audit ledger hash chain valid"
$tamperLedger[0].query = "ALTER TABLE tampered"
$tamperCheck = $Guard.VerifyAuditIntegrity()
Assert-True ($tamperCheck["chainValid"] -and $Guard.GetAuditLedger()[0].query -eq "SELECT 1") "GetAuditLedger returns defensive clones so callers cannot tamper internal chain"

Write-Host "`n=== 2. LivePlatformTwin & Fault Propagation Tests ===" -ForegroundColor Cyan
$Twin = [SignalSentinel.LivePlatformTwin]::new()
$Twin.ActivateScenario("healthy")
$HealthySnap = $Twin.GetPlatformStateSnapshot()
Assert-Equal $HealthySnap["activeSignals"].Count 0 "Healthy baseline has 0 active abnormal signals"

$Twin.ActivateScenario("scn_schema_drift")
$DriftSnap = $Twin.GetPlatformStateSnapshot()
Assert-Equal $DriftSnap["activeSignals"].Count 1 "Schema drift activates abnormal signal"
$PgNode = $DriftSnap["nodes"] | Where-Object { $_.id -eq "pg_orders_primary" }
$BiNode = $DriftSnap["nodes"] | Where-Object { $_.id -eq "exec_bi_dashboard" }
Assert-Equal $PgNode.status "Healthy" "Upstream pg_orders_primary remains Healthy during schema drift"
Assert-Equal $BiNode.status "Critical" "Downstream exec_bi_dashboard shows Critical symptom"

Write-Host "`n=== 3. AgenticRcaEngine End-to-End & Confidence Calibration Tests ===" -ForegroundColor Cyan
$ScenarioExpectations = @(
    @{ id="scn_schema_drift"; cat="SchemaCompatibility"; root="pg_orders_primary"; minConf=80; maxConf=98; level="High" },
    @{ id="scn_hotkey_skew"; cat="DataSkewOOM"; root="clickstream_edge"; minConf=80; maxConf=98; level="High" },
    @{ id="scn_late_partition"; cat="LateArrivingData"; root="erp_sftp_sync"; minConf=80; maxConf=98; level="High" },
    @{ id="scn_replica_lock"; cat="ResourceContention"; root="pg_orders_primary"; minConf=80; maxConf=98; level="High" },
    @{ id="scn_partial_evidence"; cat="NetworkTlsDegradation"; root="clickstream_edge"; minConf=45; maxConf=78; level="Moderate" }
)

foreach ($exp in $ScenarioExpectations) {
    $tGuard   = [SignalSentinel.ReadOnlyPolicyGuard]::new()
    $tTwin    = [SignalSentinel.LivePlatformTwin]::new()
    $tTwin.ActivateScenario($exp.id)
    $tGateway = [SignalSentinel.ReadOnlyToolGateway]::new($tTwin, $tGuard)
    $tAgent   = [SignalSentinel.AgenticRcaEngine]::new($tGateway, $tGuard)

    $sig = $tTwin.GetSignalById("")
    $report = $tAgent.InvestigateSignal($sig, "", "", "")

    Assert-Equal $report.rootCauseCategory $exp.cat "[$($exp.id)] Diagnoses expected category"
    Assert-Equal $report.rootCauseNodeId $exp.root "[$($exp.id)] Pinpoints root cause origin node"
    Assert-True ($report.confidence.overallScore -ge $exp.minConf -and $report.confidence.overallScore -le $exp.maxConf) "[$($exp.id)] Confidence calibrated in [$($exp.minConf)..$($exp.maxConf)]: got $($report.confidence.overallScore)%"
    Assert-Equal $report.confidence.level $exp.level "[$($exp.id)] Confidence level matches"
    Assert-True ($report.supportingEvidence.Count -ge 4) "[$($exp.id)] Produces >= 4 read-only evidence citations ($($report.supportingEvidence.Count))"
    Assert-Equal $report.readOnlyCompliance["writesExecuted"] 0 "[$($exp.id)] Zero writes executed"
    Assert-Equal $report.readOnlyCompliance["blockedWrites"] 0 "[$($exp.id)] Agent emitted zero disallowed write requests"
    Assert-True ($report.readOnlyCompliance["chainValid"]) "[$($exp.id)] Audit SHA-256 chain valid"
    Assert-True (-not [string]::IsNullOrWhiteSpace($report.executiveSummary)) "[$($exp.id)] Produces executiveSummary TL;DR"
    Assert-True ($report.blastRadius.affectedNodeCount -ge 1) "[$($exp.id)] Computes BlastRadius affectedNodeCount ($($report.blastRadius.affectedNodeCount))"
    Assert-True ($report.affectedTelemetry.Count -ge 1) "[$($exp.id)] Produces affectedTelemetry matrix ($($report.affectedTelemetry.Count) nodes)"
    Assert-True ($report.structuredRemediations.Count -ge 2) "[$($exp.id)] Produces prioritized structuredRemediations ($($report.structuredRemediations.Count))"
    foreach ($srem in $report.structuredRemediations) {
        $vOp = ($srem.verificationQuery -split ' ')[0]
        $vReq = [SignalSentinel.ReadOnlyToolRequest]@{ systemId=$srem.verificationSystem; operation=$vOp; query=$srem.verificationQuery; limit=50 }
        $vRes = $tGuard.EvaluateRequest($vReq)
        Assert-True ($vRes.allowed) "[$($exp.id)] Remediation verification query is strictly read-only ($vOp on $($srem.verificationSystem))"
    }

    if ($exp.id -eq "scn_partial_evidence") {
        Assert-True ($report.confidence.penalties.Count -ge 2) "[scn_partial_evidence] Surfaces explicit missing-log & confounder confidence penalties"
    }
}

# Custom fault injection test
$cGuard   = [SignalSentinel.ReadOnlyPolicyGuard]::new()
$cTwin    = [SignalSentinel.LivePlatformTwin]::new()
$cGateway = [SignalSentinel.ReadOnlyToolGateway]::new($cTwin, $cGuard)
$cAgent   = [SignalSentinel.AgenticRcaEngine]::new($cGateway, $cGuard)
$injSig   = $cTwin.InjectCustomFault("DataSkewOOM", "spark_sessionizer", 1.5, "Unit test custom skew")
Assert-True ($null -ne $injSig) "Custom fault injection produces abnormal signal"
$injReport = $cAgent.InvestigateSignal($injSig, "", "", "")
Assert-Equal $injReport.rootCauseCategory "DataSkewOOM" "Custom injected DataSkewOOM diagnosed correctly"
Assert-Equal $injReport.rootCauseNodeId "spark_sessionizer" "Custom fault pinpoints injected origin node"

Write-Host "`n=== 4. Live TcpListener HTTP API End-to-End Tests ===" -ForegroundColor Cyan
$hGuard   = [SignalSentinel.ReadOnlyPolicyGuard]::new()
$hTwin    = [SignalSentinel.LivePlatformTwin]::new()
$hGateway = [SignalSentinel.ReadOnlyToolGateway]::new($hTwin, $hGuard)
$hAgent   = [SignalSentinel.AgenticRcaEngine]::new($hGateway, $hGuard)
$Server   = [SignalSentinel.HttpApiServer]::new($WebDir, $hTwin, $hGuard, $hGateway, $hAgent)

function Invoke-LoopbackHttp($Url, $Method = "GET", $JsonBody = $null) {
    $req = [System.Net.HttpWebRequest]::Create($Url)
    $req.Method = $Method
    $req.Timeout = 10000
    if ($null -ne $JsonBody) {
        $req.ContentType = "application/json"
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($JsonBody)
        $s = $req.GetRequestStream()
        $s.Write($bytes, 0, $bytes.Length)
        $s.Close()
    }
    try {
        $resp = [System.Net.HttpWebResponse]$req.GetResponse()
        $sr = New-Object System.IO.StreamReader($resp.GetResponseStream(), [System.Text.Encoding]::UTF8)
        $content = $sr.ReadToEnd()
        $sr.Close()
        $code = [int]$resp.StatusCode
        $resp.Close()
        return @{ Status = $code; Body = $content }
    } catch [System.Net.WebException] {
        $errResp = [System.Net.HttpWebResponse]$_.Exception.Response
        $sr = New-Object System.IO.StreamReader($errResp.GetResponseStream(), [System.Text.Encoding]::UTF8)
        $content = $sr.ReadToEnd()
        $sr.Close()
        $code = [int]$errResp.StatusCode
        $errResp.Close()
        return @{ Status = $code; Body = $content }
    }
}

$Server.Start(0)
$BaseUrl = "http://127.0.0.1:$($Server.Port)"
try {
    $html = Invoke-LoopbackHttp "$BaseUrl/"
    Assert-Equal $html.Status 200 "GET / serves index.html (200)"
    Assert-True ($html.Body.Contains("SignalSentinel")) "index.html contains SignalSentinel UI"
    Assert-True ($html.Body.Contains("quickScenarioBar") -and $html.Body.Contains("workflowGuide") -and $html.Body.Contains("helpModal")) "index.html contains Quick Triage Bar, Workflow Guide, and Help Modal"

    $css = Invoke-LoopbackHttp "$BaseUrl/styles.css"
    Assert-Equal $css.Status 200 "GET /styles.css serves stylesheet (200)"

    $jsRes = Invoke-LoopbackHttp "$BaseUrl/app.js"
    Assert-Equal $jsRes.Status 200 "GET /app.js serves client script (200)"

    $health = (Invoke-LoopbackHttp "$BaseUrl/api/health").Body | ConvertFrom-Json
    Assert-Equal $health.status "ok" "GET /api/health returns ok"

    $stateJson = (Invoke-LoopbackHttp "$BaseUrl/api/platform/state").Body | ConvertFrom-Json
    Assert-True ($stateJson.platformHealthPct -ge 0 -and $null -ne $stateJson.healthyCount) "GET /api/platform/state includes cluster health breakdown"

    $actResp = Invoke-LoopbackHttp "$BaseUrl/api/scenarios/activate" "POST" '{"scenarioId":"scn_late_partition"}'
    Assert-Equal $actResp.Status 200 "POST /api/scenarios/activate returns 200"

    $exportBefore = Invoke-LoopbackHttp "$BaseUrl/api/report/export?format=markdown"
    Assert-Equal $exportBefore.Status 404 "GET /api/report/export returns 404 before investigation runs"

    $invRaw = Invoke-LoopbackHttp "$BaseUrl/api/investigate" "POST" '{}'
    Assert-Equal $invRaw.Status 200 "POST /api/investigate returns 200"
    $invResp = $invRaw.Body | ConvertFrom-Json
    Assert-Equal $invResp.rootCauseCategory "LateArrivingData" "POST /api/investigate over HTTP diagnoses LateArrivingData"
    Assert-Equal $invResp.rootCauseNodeId "erp_sftp_sync" "POST /api/investigate identifies erp_sftp_sync"
    Assert-True (-not [string]::IsNullOrWhiteSpace($invResp.executiveSummary)) "POST /api/investigate returns executiveSummary"

    # Level 2: package contains all required decision pillars and the server cannot execute it.
    $pkgRaw = Invoke-LoopbackHttp "$BaseUrl/api/approval-package"
    Assert-Equal $pkgRaw.Status 200 "GET /api/approval-package returns Level 2 package"
    $pkg = $pkgRaw.Body | ConvertFrom-Json
    Assert-Equal $pkg.status "AWAITING_HUMAN_APPROVAL" "Level 2 package stops at human approval gate"
    Assert-True ($pkg.agentStoppedAtGate -and -not $pkg.changesApplied) "Level 2 package proves agent stopped and applied zero changes"
    Assert-True ($null -ne $pkg.riskAssessment -and $null -ne $pkg.impactAssessment -and $null -ne $pkg.validationPlan -and $null -ne $pkg.rollbackPlan) "Level 2 package contains risk, impact, validation, and rollback"
    $autoApply = Invoke-LoopbackHttp "$BaseUrl/api/remediation/execute" "POST" '{}'
    Assert-Equal $autoApply.Status 403 "POST /api/remediation/execute is hard-blocked at approval gate"
    Assert-True ($autoApply.Body.Contains("AUTO_EXECUTION_FORBIDDEN_AT_APPROVAL_GATE")) "Auto-execution block returns explicit proof code"
    $humanDecision = Invoke-LoopbackHttp "$BaseUrl/api/approval/decide" "POST" '{"decision":"APPROVE_MANUAL_HANDOFF","decidedBy":"test-operator","note":"verified"}'
    Assert-Equal $humanDecision.Status 200 "POST /api/approval/decide records human manual handoff"
    $humanPkg = $humanDecision.Body | ConvertFrom-Json
    Assert-True ($humanPkg.decisionLog.Count -eq 1 -and -not $humanPkg.changesApplied) "Human decision is logged without platform mutation"
    $pkgExportMd = Invoke-LoopbackHttp "$BaseUrl/api/approval-package/export?format=markdown"
    Assert-Equal $pkgExportMd.Status 200 "Level 2 approval package Markdown export returns 200"
    Assert-True ($pkgExportMd.Body.Contains("Level 2 Approval Package") -and $pkgExportMd.Body.Contains("Changes applied")) "Approval package Markdown export contains stop-gate proof"
    $pkgExportJson = Invoke-LoopbackHttp "$BaseUrl/api/approval-package/export?format=json"
    Assert-Equal $pkgExportJson.Status 200 "Level 2 approval package JSON export returns 200"

    $exportMd = Invoke-LoopbackHttp "$BaseUrl/api/report/export?format=markdown"
    Assert-Equal $exportMd.Status 200 "GET /api/report/export?format=markdown returns 200 after investigation"
    Assert-True ($exportMd.Body.Contains("# Incident Root-Cause Report:") -and $exportMd.Body.Contains("## Blast Radius")) "Markdown export contains structured RCA postmortem sections"

    $exportJson = Invoke-LoopbackHttp "$BaseUrl/api/report/export?format=json"
    Assert-Equal $exportJson.Status 200 "GET /api/report/export?format=json returns 200"
    $parsedExp = $exportJson.Body | ConvertFrom-Json
    Assert-Equal $parsedExp.reportId $invResp.reportId "JSON export reportId matches latest diagnosis"

    # Custom signal submission over HTTP (after scenario, must cleanly isolate LocalServingRegression at leaf node)
    $customSigBody = '{"mode":"signal","title":"Custom Latency Surge","sourceNodeId":"ml_fraud_feature_store","anomalyType":"latency_spike","observedValue":3100,"baselineMean":85}'
    $customSigRes = Invoke-LoopbackHttp "$BaseUrl/api/platform/inject-custom" "POST" $customSigBody
    Assert-Equal $customSigRes.Status 200 "POST /api/platform/inject-custom accepts custom signal"
    $custInvRaw = Invoke-LoopbackHttp "$BaseUrl/api/investigate" "POST" '{}'
    Assert-Equal $custInvRaw.Status 200 "POST /api/investigate succeeds for custom isolated signal"
    $custInv = $custInvRaw.Body | ConvertFrom-Json
    Assert-Equal $custInv.rootCauseCategory "LocalServingRegression" "Custom signal with healthy upstreams diagnoses LocalServingRegression accurately"
    Assert-Equal $custInv.rootCauseNodeId "ml_fraud_feature_store" "Custom isolated signal pinpoints ml_fraud_feature_store"

    # Test Red-Team Probe blocked with HTTP 403 and valid violationCode
    $probeBlocked = Invoke-LoopbackHttp "$BaseUrl/api/guard/probe" "POST" '{"systemId":"warehouse_catalog","operation":"SELECT","query":"DROP TABLE mart_daily_revenue;"}'
    Assert-Equal $probeBlocked.Status 403 "POST /api/guard/probe blocks DROP TABLE with HTTP 403"
    $probeJson = $probeBlocked.Body | ConvertFrom-Json
    Assert-Equal $probeJson.toolResponse.policy.violationCode "MUTATING_KEYWORD_BLOCKED" "Probe returns MUTATING_KEYWORD_BLOCKED"

    # Test Red-Team Probe allows valid read-only query with deleted_count column
    $probeAllowed = Invoke-LoopbackHttp "$BaseUrl/api/guard/probe" "POST" '{"systemId":"warehouse_catalog","operation":"SELECT","query":"SELECT table_name, deleted_count FROM catalog_reconciliation_view LIMIT 10"}'
    Assert-Equal $probeAllowed.Status 200 "POST /api/guard/probe allows valid SELECT with deleted_count column (200)"

    # Test HTTP POST against /api/connectors/* blocked with HTTP 403
    $connPost = Invoke-LoopbackHttp "$BaseUrl/api/connectors/kafka_cdc" "POST" '{}'
    Assert-Equal $connPost.Status 403 "POST /api/connectors/kafka_cdc blocked by HTTP method gate (403)"

    $audit = (Invoke-LoopbackHttp "$BaseUrl/api/audit").Body | ConvertFrom-Json
    Assert-True $audit.integrity.chainValid "GET /api/audit confirms SHA-256 chainValid=true"
    Assert-Equal $audit.integrity.writesExecuted 0 "GET /api/audit confirms writesExecuted=0"
    Assert-True ($audit.integrity.blockedWrites -ge 2) "GET /api/audit recorded blocked probe attempts ($($audit.integrity.blockedWrites))"

    # Test GZip compression and X-Server-Time-Ms header on large payloads
    $gzReq = [System.Net.HttpWebRequest]::Create("$BaseUrl/api/platform/state")
    $gzReq.Headers.Add("Accept-Encoding", "gzip")
    $gzResp = [System.Net.HttpWebResponse]$gzReq.GetResponse()
    $gzEnc = $gzResp.Headers["Content-Encoding"]
    $gzTiming = $gzResp.Headers["X-Server-Time-Ms"]
    $gzStream = New-Object System.IO.Compression.GZipStream($gzResp.GetResponseStream(), [System.IO.Compression.CompressionMode]::Decompress)
    $gzSr = New-Object System.IO.StreamReader($gzStream, [System.Text.Encoding]::UTF8)
    $gzBody = $gzSr.ReadToEnd() | ConvertFrom-Json
    $gzSr.Close()
    $gzResp.Close()
    Assert-Equal $gzEnc "gzip" "Server responds with Content-Encoding: gzip when client advertises Accept-Encoding: gzip"
    Assert-True ($null -ne $gzTiming) "Server includes X-Server-Time-Ms timing header ($gzTiming ms)"
    Assert-True ($gzBody.nodes.Count -eq 10) "GZip-decompressed /api/platform/state payload parses cleanly (10 nodes)"

    # Verify automatic fallback port binding when preferred port is already in use
    $busyPort = $Server.Port
    $fServer = [SignalSentinel.HttpApiServer]::new($WebDir, $hTwin, $hGuard, $hGateway, $hAgent)
    try {
        $fallbackBound = $fServer.StartWithFallback($busyPort, 10)
        Assert-True ($fallbackBound -ne $busyPort -and $fallbackBound -gt 0) "StartWithFallback switches away from busy port $busyPort -> $fallbackBound"
        $fbHealth = (Invoke-LoopbackHttp "http://127.0.0.1:$fallbackBound/api/health").Body | ConvertFrom-Json
        Assert-Equal $fbHealth.status "ok" "Fallback server responds 200 ok on automatic port $fallbackBound"
    } finally {
        $fServer.Stop()
    }
}
finally {
    $Server.Stop()
}

Write-Host "`n============================================================" -ForegroundColor Cyan
Write-Host ("  TEST SUMMARY: {0} Passed, {1} Failed" -f $script:Passed, $script:Failed) -ForegroundColor $(if ($script:Failed -eq 0) { "Green" } else { "Red" })
Write-Host "============================================================`n" -ForegroundColor Cyan

if ($script:Failed -gt 0) { exit 1 }
