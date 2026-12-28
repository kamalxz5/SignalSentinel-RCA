function Import-SignalSentinelEngine {
    param([string]$RootDir)

    $SrcDir = Join-Path $RootDir "src"
    $SourceFiles = @(
        (Join-Path $SrcDir "DomainModels.cs"),
        (Join-Path $SrcDir "ReadOnlyGuard.cs"),
        (Join-Path $SrcDir "LivePlatformTwin.cs"),
        (Join-Path $SrcDir "AgenticRcaEngine.cs"),
        (Join-Path $SrcDir "RemediationAndApprovalEngine.cs"),
        (Join-Path $SrcDir "HttpApiServer.cs")
    )

    if (-not ("SignalSentinel.HttpApiServer" -as [type])) {
        Add-Type -Path $SourceFiles -ReferencedAssemblies @("System.Web.Extensions")
    }
}
