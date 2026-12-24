param(
    [int]$Port = 8787,
    [switch]$OpenBrowser
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
$WebDir  = Join-Path $RootDir "web"
. (Join-Path $PSScriptRoot "Load-Engine.ps1")
Import-SignalSentinelEngine -RootDir $RootDir

$Twin    = [SignalSentinel.LivePlatformTwin]::new()
$Guard   = [SignalSentinel.ReadOnlyPolicyGuard]::new()
$Gateway = [SignalSentinel.ReadOnlyToolGateway]::new($Twin, $Guard)
$Agent   = [SignalSentinel.AgenticRcaEngine]::new($Gateway, $Guard)
$Server  = [SignalSentinel.HttpApiServer]::new($WebDir, $Twin, $Guard, $Gateway, $Agent)

$BoundPort = $Server.StartWithFallback($Port, 20)
$Url = "http://127.0.0.1:$BoundPort/"

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  SignalSentinel RCA - Read-Only AI Agentic Demo Software" -ForegroundColor Cyan
if ($BoundPort -ne $Port) {
    Write-Host "  [Notice] Port $Port was busy -> switched to fallback port $BoundPort" -ForegroundColor Yellow
}
Write-Host "  Listening on: $Url" -ForegroundColor Green
Write-Host "  Read-Only Enforcement: ACTIVE (SHA-256 Audit Ledger)" -ForegroundColor Green
Write-Host "  Press Ctrl+C to stop the server." -ForegroundColor DarkGray
Write-Host "============================================================" -ForegroundColor Cyan

if ($OpenBrowser) {
    Start-Process $Url
}

try {
    while ($Server.IsRunning) {
        Start-Sleep -Milliseconds 500
    }
}
finally {
    $Server.Stop()
    Write-Host "Server stopped cleanly." -ForegroundColor Yellow
}
