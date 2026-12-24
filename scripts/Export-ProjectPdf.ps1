param(
    [string]$OutputPath = ""
)

$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($OutputPath)) {
    $OutputPath = Join-Path $RootDir "SignalSentinel-RCA-Project.pdf"
}

$ExporterCs = Join-Path $PSScriptRoot "PdfExporter.cs"
if (-not ("SignalSentinel.Export.PdfProjectExporter" -as [type])) {
    Add-Type -Path $ExporterCs
}

$Manifest = @(
    @{ Path = "README.md"; Role = "Project documentation & run guide" },
    @{ Path = "start-demo.bat"; Role = "One-click Windows demo launcher" },
    @{ Path = "scripts\Load-Engine.ps1"; Role = "Shared C# Add-Type engine loader" },
    @{ Path = "scripts\Start-Server.ps1"; Role = "Local HTTP server startup script" },
    @{ Path = "scripts\PdfExporter.cs"; Role = "Pure .NET PDF 1.4 dossier & code exporter" },
    @{ Path = "scripts\Export-ProjectPdf.ps1"; Role = "CLI script to export project into PDF" },
    @{ Path = "src\DomainModels.cs"; Role = "Core domain contracts & audit DTOs" },
    @{ Path = "src\ReadOnlyGuard.cs"; Role = "Policy firewall, SQL lexer & SHA-256 ledger" },
    @{ Path = "src\LivePlatformTwin.cs"; Role = "10-node DAG twin & ReadOnlyToolGateway" },
    @{ Path = "src\AgenticRcaEngine.cs"; Role = "Bayesian agentic loop & confidence calibrator" },
    @{ Path = "src\HttpApiServer.cs"; Role = "Zero-dep TcpListener HTTP API & static host" },
    @{ Path = "web\index.html"; Role = "Observability & RCA console markup" },
    @{ Path = "web\styles.css"; Role = "Dark-mode dashboard stylesheet" },
    @{ Path = "web\app.js"; Role = "SVG topology, trace playback & guard UI logic" },
    @{ Path = "tests\Run-Tests.ps1"; Role = "152-assertion security, RCA, export & HTTP suite" },
    @{ Path = "tests\Run-UiE2ETests.ps1"; Role = "12-assertion headless Edge/Chrome CDP UI E2E suite" },
    @{ Path = "package.json"; Role = "Playwright test manifest for Node/CI environments" },
    @{ Path = "playwright.config.mjs"; Role = "Playwright browser test & server configuration" },
    @{ Path = "tests\playwright\signalsentinel.spec.mjs"; Role = "Playwright click-flow UI E2E test specification" }
)

$Entries = New-Object 'System.Collections.Generic.List[SignalSentinel.Export.ProjectFileEntry]'
foreach ($m in $Manifest) {
    $full = Join-Path $RootDir $m.Path
    if (Test-Path $full) {
        $text = Get-Content -Path $full -Raw -Encoding UTF8
        $lines = ($text -split "`r?`n").Count
        $bytes = (Get-Item $full).Length

        $entry = [SignalSentinel.Export.ProjectFileEntry]::new()
        $entry.RelativePath = $m.Path -replace '\\', '/'
        $entry.Role = $m.Role
        $entry.Content = $text
        $entry.LineCount = $lines
        $entry.ByteSize = $bytes
        $Entries.Add($entry)
    }
}

$Exporter = [SignalSentinel.Export.PdfProjectExporter]::new()
$Exporter.Export($OutputPath, $Entries)

Write-Host "PDF generated successfully:" -ForegroundColor Green
Write-Host "  Path:  $OutputPath"
Write-Host "  Pages: $($Exporter.PageCount)"
Write-Host "  Size:  $((Get-Item $OutputPath).Length) bytes"
