$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
$WebDir  = Join-Path $RootDir "web"
. (Join-Path (Join-Path $RootDir "scripts") "Load-Engine.ps1")
Import-SignalSentinelEngine -RootDir $RootDir

if (-not ("SignalSentinel.Tests.CdpBridge" -as [type])) {
    Add-Type -TypeDefinition @"
using System;
using System.Collections.Generic;
using System.IO;
using System.Net.WebSockets;
using System.Text;
using System.Threading;
using System.Web.Script.Serialization;

namespace SignalSentinel.Tests
{
    public class CdpBridge : IDisposable
    {
        private readonly ClientWebSocket _ws = new ClientWebSocket();
        private readonly JavaScriptSerializer _json = new JavaScriptSerializer();
        private readonly List<string> _jsErrors = new List<string>();
        private int _nextId = 1;

        public CdpBridge()
        {
            _json.MaxJsonLength = 16 * 1024 * 1024;
            _ws.Options.Proxy = null;
        }

        public List<string> JsErrors { get { return _jsErrors; } }

        public void Connect(string wsUrl)
        {
            CancellationTokenSource cts = new CancellationTokenSource(10000);
            _ws.ConnectAsync(new Uri(wsUrl), cts.Token).GetAwaiter().GetResult();
            Call("Runtime.enable", new Dictionary<string, object>());
            Call("Page.enable", new Dictionary<string, object>());
        }

        public Dictionary<string, object> Call(string method, Dictionary<string, object> paramObj)
        {
            int id = _nextId++;
            Dictionary<string, object> req = new Dictionary<string, object>();
            req["id"] = id;
            req["method"] = method;
            if (paramObj != null) req["params"] = paramObj;

            byte[] bytes = Encoding.UTF8.GetBytes(_json.Serialize(req));
            CancellationTokenSource sendCts = new CancellationTokenSource(10000);
            _ws.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, sendCts.Token).GetAwaiter().GetResult();

            byte[] buf = new byte[16384];
            DateTime deadline = DateTime.UtcNow.AddSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                MemoryStream ms = new MemoryStream();
                WebSocketReceiveResult res;
                do
                {
                    CancellationTokenSource recvCts = new CancellationTokenSource(10000);
                    res = _ws.ReceiveAsync(new ArraySegment<byte>(buf), recvCts.Token).GetAwaiter().GetResult();
                    if (res.MessageType == WebSocketMessageType.Close) return new Dictionary<string, object>();
                    ms.Write(buf, 0, res.Count);
                } while (!res.EndOfMessage);

                string text = Encoding.UTF8.GetString(ms.ToArray());
                Dictionary<string, object> msg = _json.Deserialize<Dictionary<string, object>>(text);
                if (msg == null) continue;

                if (msg.ContainsKey("method"))
                {
                    string ev = Convert.ToString(msg["method"]);
                    if (ev == "Runtime.exceptionThrown")
                    {
                        _jsErrors.Add("Runtime.exceptionThrown: " + text);
                    }
                    else if (ev == "Runtime.consoleAPICalled" && msg.ContainsKey("params"))
                    {
                        Dictionary<string, object> p = msg["params"] as Dictionary<string, object>;
                        if (p != null && Convert.ToString(p["type"]) == "error")
                        {
                            _jsErrors.Add("console.error: " + text);
                        }
                    }
                }

                if (msg.ContainsKey("id") && Convert.ToInt32(msg["id"]) == id)
                {
                    return msg;
                }
            }
            throw new TimeoutException("Timed out waiting for CDP response: " + method);
        }

        public string EvalString(string expression)
        {
            Dictionary<string, object> p = new Dictionary<string, object>();
            p["expression"] = "(function(){ return JSON.stringify(" + expression + "); })()";
            p["returnByValue"] = true;
            Dictionary<string, object> resp = Call("Runtime.evaluate", p);
            if (!resp.ContainsKey("result")) return "";
            Dictionary<string, object> outer = resp["result"] as Dictionary<string, object>;
            if (outer == null || !outer.ContainsKey("result")) return "";
            Dictionary<string, object> inner = outer["result"] as Dictionary<string, object>;
            if (inner == null || !inner.ContainsKey("value") || inner["value"] == null) return "";
            return Convert.ToString(inner["value"]);
        }

        public void Dispose()
        {
            try
            {
                if (_ws.State == WebSocketState.Open)
                {
                    CancellationTokenSource cts = new CancellationTokenSource(2000);
                    _ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token).GetAwaiter().GetResult();
                }
            }
            catch { }
            try { _ws.Dispose(); } catch { }
        }
    }
}
"@ -ReferencedAssemblies @("System.Web.Extensions")
}

$BrowserPath = @(
    "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    "C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    "C:\Program Files\Google\Chrome\Application\chrome.exe",
    "C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    "$env:LOCALAPPDATA\Google\Chrome\Application\chrome.exe"
) | Where-Object { Test-Path $_ } | Select-Object -First 1

if (-not $BrowserPath) {
    Write-Host "[SKIP] Neither Microsoft Edge nor Chrome found for UI E2E tests." -ForegroundColor Yellow
    exit 0
}

$script:Passed = 0
$script:Failed = 0

function Assert-UiTrue($Cond, $Name) {
    if ($Cond) {
        $script:Passed++
        Write-Host "  [PASS] $Name" -ForegroundColor Green
    } else {
        $script:Failed++
        Write-Host "  [FAIL] $Name" -ForegroundColor Red
    }
}

function Find-FreeTcpPort {
    $l = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, 0)
    $l.Start()
    $p = ([System.Net.IPEndPoint]$l.LocalEndpoint).Port
    $l.Stop()
    return $p
}

function Wait-ForJsCondition($Cdp, $JsCondition, $TimeoutMs = 9000) {
    $deadline = [DateTime]::UtcNow.AddMilliseconds($TimeoutMs)
    while ([DateTime]::UtcNow -lt $deadline) {
        $val = $Cdp.EvalString("Boolean($JsCondition)")
        if ($val -eq "true") { return $true }
        Start-Sleep -Milliseconds 150
    }
    return $false
}

function Save-CdpScreenshot($Cdp, [string]$Path) {
    $params = New-Object 'System.Collections.Generic.Dictionary[string,object]'
    $params["format"] = "png"
    $params["captureBeyondViewport"] = $true
    $response = $Cdp.Call("Page.captureScreenshot", $params)
    $result = $response["result"]
    if ($null -eq $result -or -not $result.ContainsKey("data")) { throw "Browser did not return screenshot data." }
    [System.IO.File]::WriteAllBytes($Path, [System.Convert]::FromBase64String([string]$result["data"]))
    Write-Host "Saved screenshot: $Path"
}

Write-Host "`n=== SignalSentinel Live Real-Browser UI E2E Tests (Headless Chromium CDP) ===" -ForegroundColor Cyan

$Guard   = [SignalSentinel.ReadOnlyPolicyGuard]::new()
$Twin    = [SignalSentinel.LivePlatformTwin]::new()
$Gateway = [SignalSentinel.ReadOnlyToolGateway]::new($Twin, $Guard)
$Agent   = [SignalSentinel.AgenticRcaEngine]::new($Gateway, $Guard)
$Server  = [SignalSentinel.HttpApiServer]::new($WebDir, $Twin, $Guard, $Gateway, $Agent)

$CdpPort = Find-FreeTcpPort
$TmpProfile = Join-Path $env:TEMP ("ss_e2e_profile_" + [guid]::NewGuid().ToString("N").Substring(0, 8))
$BrowserProc = $null
$Cdp = $null

$Server.Start(0)
$BaseUrl = "http://127.0.0.1:$($Server.Port)/"

try {
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $BrowserPath
    $psi.Arguments = "--headless=new --disable-gpu --no-first-run --no-default-browser-check --disable-extensions --disable-background-networking --disable-component-update --disable-default-apps --no-proxy-server --remote-allow-origins=* --log-level=3 --remote-debugging-port=$CdpPort --user-data-dir=`"$TmpProfile`" about:blank"
    $psi.UseShellExecute = $false
    $BrowserProc = [System.Diagnostics.Process]::Start($psi)

    # Wait for CDP /json/list target
    $wsUrl = $null
    $wc = New-Object System.Net.WebClient
    $wc.Proxy = $null
    $deadline = [DateTime]::UtcNow.AddSeconds(30)
    while ([DateTime]::UtcNow -lt $deadline) {
        try {
            $rawList = $wc.DownloadString("http://127.0.0.1:$CdpPort/json/list") | ConvertFrom-Json
            $pageTarget = $rawList | Where-Object { $_.type -eq "page" } | Select-Object -First 1
            if ($pageTarget -and $pageTarget.webSocketDebuggerUrl) {
                $wsUrl = $pageTarget.webSocketDebuggerUrl
                break
            }
        } catch {}
        Start-Sleep -Milliseconds 250
    }

    Assert-UiTrue ($null -ne $wsUrl) "Headless browser attached to $BaseUrl via CDP"
    if ($wsUrl) {
        $Cdp = New-Object SignalSentinel.Tests.CdpBridge
        $Cdp.Connect($wsUrl)
        $navParams = New-Object 'System.Collections.Generic.Dictionary[string,object]'
        $navParams["url"] = $BaseUrl
        $null = $Cdp.Call("Page.navigate", $navParams)

        # Wait for initial topology & quick scenario bar render
        $loaded = Wait-ForJsCondition $Cdp 'document.querySelectorAll("#dagSvg .dag-node").length === 10 && document.querySelectorAll("#quickScenarioBar .scenario-pill").length >= 6' 15000
        Assert-UiTrue $loaded "Initial page renders 10 DAG nodes and >=6 Quick Scenario pills"
        $assetsDir = Join-Path $RootDir "docs\assets"
        New-Item -ItemType Directory -Force -Path $assetsDir | Out-Null
        Save-CdpScreenshot $Cdp (Join-Path $assetsDir "dashboard-overview.png")

        # Enable auto-run and trigger change event
        $null = $Cdp.EvalString('(function(){ var chk = document.getElementById("chkAutoRun"); chk.checked = true; chk.dispatchEvent(new Event("change")); return true; })()')

        # 1. Click Hot-Key Skew scenario pill -> auto-runs investigation & test Skip Replay + Diagnosis Ready banner
        $null = $Cdp.EvalString('(function(){ document.querySelector("[data-scenario-id=''scn_hotkey_skew'']").click(); return true; })()')
        $runningSeen = Wait-ForJsCondition $Cdp 'document.getElementById("invStatusBadge").textContent.trim().length > 0' 8000
        Assert-UiTrue $runningSeen "Clicking scenario pill triggers auto-investigation banner"

        # Wait for Skip Replay button if replay is running and click it, or proceed if already finished
        $null = Wait-ForJsCondition $Cdp '(function(){ var b = document.getElementById("btnSkipReplay"); if (b && !b.classList.contains("hidden")) { b.click(); return true; } return document.getElementById("invStatusBadge").textContent.indexOf("DIAGNOSIS READY") >= 0; })()' 10000

        $diagReady = Wait-ForJsCondition $Cdp 'document.getElementById("invStatusBadge").textContent.indexOf("DIAGNOSIS READY") >= 0 && document.querySelector(".diagnosis-ready-pill") !== null' 10000
        Assert-UiTrue $diagReady "Prominent DIAGNOSIS READY banner and diagnosis pill rendered for scn_hotkey_skew"

        $diagSnap = $Cdp.EvalString('({ text: document.getElementById("diagnosisContainer").innerText, status: document.getElementById("invStatusText").textContent })') | ConvertFrom-Json
        Assert-UiTrue ($diagSnap.text.Contains("DataSkewOOM") -and $diagSnap.text.Contains("clickstream_edge")) "Browser UI shows DataSkewOOM root cause at clickstream_edge"

        # Level 2 package is visible and exposes a live proof that automation cannot apply the recommendation.
        $null = $Cdp.EvalString('(function(){ document.querySelector("[data-tab=''approval'']").click(); return true; })()')
        $approvalLoaded = Wait-ForJsCondition $Cdp 'document.getElementById("approvalContainer").innerText.indexOf("AWAITING_HUMAN_APPROVAL") >= 0 && document.getElementById("approvalContainer").innerText.indexOf("0 CHANGES APPLIED") >= 0' 8000
        Assert-UiTrue $approvalLoaded "Level 2 Approval Gate displays mandatory stop and zero-change proof"
        $null = $Cdp.EvalString('(function(){ document.getElementById("btnProveAutoBlocked").click(); return true; })()')
        $autoBlocked = Wait-ForJsCondition $Cdp 'document.getElementById("approvalResult").textContent.indexOf("AUTO_EXECUTION_FORBIDDEN_AT_APPROVAL_GATE") >= 0' 8000
        Assert-UiTrue $autoBlocked "Level 2 UI proves auto-apply is blocked with explicit 403 code"
        Save-CdpScreenshot $Cdp (Join-Path $assetsDir "approval-gate-proof.png")

        # 2. Switch to Security Guard tab & click "Run All 5 Probes"
        $null = $Cdp.EvalString('(function(){ document.querySelector("[data-tab=''guard'']").click(); return true; })()')
        $null = $Cdp.EvalString('(function(){ document.getElementById("btnRunAllProbes").click(); return true; })()')
        $allVerified = Wait-ForJsCondition $Cdp 'document.getElementById("probeMatrixSummary").textContent.indexOf("5 / 5") >= 0' 8000
        Assert-UiTrue $allVerified "Red-Team Run All Probes button verifies 5 / 5 probes with persistent individual badges"

        $badgesJson = $Cdp.EvalString('Array.from(document.querySelectorAll("[data-probe-status-for]")).map(function(x){ return x.getAttribute("data-probe-status-for") + ":" + x.textContent.trim(); })') | ConvertFrom-Json
        $blockedCnt = ($badgesJson | Where-Object { $_ -like "*BLOCKED 403*" }).Count
        $allowedCnt = ($badgesJson | Where-Object { $_ -like "*ALLOWED 200*" }).Count
        Assert-UiTrue ($blockedCnt -eq 4 -and $allowedCnt -eq 1) "Security probe buttons show persistent badges (4 BLOCKED 403, 1 ALLOWED 200)"

        # Switch away and back to confirm persistent probe badges survive tab navigation
        $null = $Cdp.EvalString('(function(){ document.querySelector("[data-tab=''diagnosis'']").click(); document.querySelector("[data-tab=''guard'']").click(); return true; })()')
        $persisted = $Cdp.EvalString('document.getElementById("probeMatrixSummary").textContent.indexOf("5 / 5") >= 0')
        Assert-UiTrue ($persisted -eq "true") "Persistent probe status summary preserved across tab switches"

        # 3. Switch to Custom Fault & Signal Lab -> disable step animation -> click 1-click Spark OOM preset -> verify Custom Reset banner appears
        $null = $Cdp.EvalString('(function(){ var anim = document.getElementById("chkAnimateSteps"); anim.checked = false; anim.dispatchEvent(new Event("change")); document.querySelector("[data-tab=''faultlab'']").click(); return true; })()')
        $null = $Cdp.EvalString('(function(){ document.querySelector("[data-lab-preset=''spark_oom'']").click(); return true; })()')
        $customDiagDone = Wait-ForJsCondition $Cdp 'document.getElementById("invStatusBadge").textContent.indexOf("DIAGNOSIS READY") >= 0 && !document.getElementById("customResetBanner").classList.contains("hidden")' 8000
        Assert-UiTrue $customDiagDone "Custom Spark OOM fault finishes diagnosis and displays prominent Custom Reset Reminder banner"

        $null = $Cdp.EvalString('(function(){ document.getElementById("btnResetHealthyBanner").click(); return true; })()')
        $resetDone = Wait-ForJsCondition $Cdp 'document.getElementById("customResetBanner").classList.contains("hidden") && document.getElementById("signalSeverity").textContent.trim() === "NORMAL"' 6000
        Assert-UiTrue $resetDone "Clicking Reset to Healthy clears custom state banner and restores NORMAL baseline"

        # 4. Enable Auto-reset after diagnosis -> inject Leaf Feature Store Latency -> report remains visible while backend resets healthy!
        $null = $Cdp.EvalString('(function(){ document.querySelector("[data-tab=''faultlab'']").click(); return true; })()')
        $null = $Cdp.EvalString('(function(){ var ar = document.getElementById("chkAutoResetCustom"); if (ar) { ar.checked = true; ar.dispatchEvent(new Event("change")); } document.querySelector("[data-lab-preset=''leaf_bug'']").click(); return true; })()')
        $autoResetDone = Wait-ForJsCondition $Cdp 'document.getElementById("diagnosisContainer").innerText.indexOf("LocalServingRegression") >= 0 && document.getElementById("signalSeverity").textContent.trim() === "NORMAL"' 8000
        Assert-UiTrue $autoResetDone "Auto-reset restores backend to Healthy after diagnosis while keeping completed report visible on screen"

        Assert-UiTrue ($Cdp.JsErrors.Count -eq 0) "Zero uncaught browser JS runtime or console errors during full E2E click flow ($($Cdp.JsErrors.Count))"
        if ($Cdp.JsErrors.Count -gt 0) {
            $Cdp.JsErrors | ForEach-Object { Write-Host "    JS Error: $_" -ForegroundColor DarkRed }
        }
    }
}
finally {
    if ($Cdp) { $Cdp.Dispose() }
    if ($BrowserProc -and -not $BrowserProc.HasExited) {
        try { $BrowserProc.Kill(); $null = $BrowserProc.WaitForExit(3000) } catch {}
    }
    $Server.Stop()
    Remove-Item -Path $TmpProfile -Recurse -Force -ErrorAction SilentlyContinue
}

Write-Host "`n============================================================" -ForegroundColor Cyan
Write-Host ("  UI E2E SUMMARY: {0} Passed, {1} Failed" -f $script:Passed, $script:Failed) -ForegroundColor $(if ($script:Failed -eq 0) { "Green" } else { "Red" })
Write-Host "============================================================`n" -ForegroundColor Cyan

if ($script:Failed -gt 0) { exit 1 }
