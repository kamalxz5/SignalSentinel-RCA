param([string]$OutputPath = "")
$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($OutputPath)) { $OutputPath = Join-Path $RootDir "docs\SignalSentinel-Level2-Submission-Bundle.pdf" }
if (-not ("SignalSentinel.Export.PdfProjectExporter" -as [type])) { Add-Type -Path (Join-Path $PSScriptRoot "PdfExporter.cs") }
$manifest = @(
  @{Path="SUBMISSION.md";Role="Level 2 requirement mapping and submission summary"},
  @{Path="README.md";Role="Architecture, safety boundary and run guide"},
  @{Path="docs\LEVEL2_DESIGN.md";Role="Judge demo workflow and design rationale"},
  @{Path="docs\DEMO_VIDEO_SCRIPT.md";Role="Two-minute video narration"}
)
$entries = New-Object 'System.Collections.Generic.List[SignalSentinel.Export.ProjectFileEntry]'
foreach($m in $manifest){$full=Join-Path $RootDir $m.Path;$e=[SignalSentinel.Export.ProjectFileEntry]::new();$e.RelativePath=$m.Path -replace '\\','/';$e.Role=$m.Role;$e.Content=Get-Content $full -Raw -Encoding UTF8;$e.LineCount=($e.Content -split "`r?`n").Count;$e.ByteSize=(Get-Item $full).Length;$entries.Add($e)}
$exporter=[SignalSentinel.Export.PdfProjectExporter]::new();$exporter.Export($OutputPath,$entries);Write-Host "Generated $OutputPath ($($exporter.PageCount) pages)"
