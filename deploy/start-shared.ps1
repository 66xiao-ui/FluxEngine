[CmdletBinding()]
param(
    [string]$Exe = (Join-Path $PSScriptRoot '..\dist\flux-engine-ultra.exe'),
    [string]$DataDir = (Join-Path $PSScriptRoot '..\data-ultra-shared'),
    [ValidateRange(0,62)][int]$CpuIndex = 0,
    [ValidateRange(1,2000000)][int]$JobsPerSecond = 2000,
    [ValidateRange(1,512)][int]$BurstJobs = 128
)
$ErrorActionPreference = 'Stop'
if (-not (Test-Path -LiteralPath $Exe -PathType Leaf)) {throw 'Set -Exe to the built flux-engine binary.'}
if (-not $env:FLUX_TOKEN -or $env:FLUX_TOKEN.Length -lt 32) {throw 'Set FLUX_TOKEN in your environment before starting.'}
$me = [System.Diagnostics.Process]::GetCurrentProcess()
$oldMask = $me.ProcessorAffinity.ToInt64()
$mask = [long]1 -shl $CpuIndex
if (($oldMask -band $mask) -eq 0) {throw 'Select an available logical CPU with -CpuIndex.'}
$vars = @{
 FLUX_MODE='durable'; FLUX_DATA=([System.IO.Path]::GetFullPath($DataDir))
 FLUX_HTTP_JOBS_PER_SEC=$JobsPerSecond; FLUX_HTTP_BURST_JOBS=$BurstJobs
 FLUX_CPU_WORKERS=1; FLUX_IO_WORKERS=1; FLUX_HTTP_THREADS=1
 FLUX_PREFETCH=8; FLUX_CPU_MESSAGE_BATCH=1; FLUX_CONNECTIONS=64
}
$old = @{}
foreach ($key in $vars.Keys) {$old[$key]=[Environment]::GetEnvironmentVariable($key,'Process')}
try {
    $me.ProcessorAffinity = [IntPtr]$mask
    foreach ($key in $vars.Keys) {[Environment]::SetEnvironmentVariable($key,[string]$vars[$key],'Process')}
    Write-Output "Flux shared: CPU $CpuIndex; at most $JobsPerSecond admitted HTTP jobs/s plus burst $BurstJobs. Other services are not modified."
    & $Exe
    $code = $LASTEXITCODE
} finally {
    foreach ($key in $old.Keys) {[Environment]::SetEnvironmentVariable($key,$old[$key],'Process')}
    $me.ProcessorAffinity = [IntPtr]$oldMask
    $me.Dispose()
}
if ($code -ne 0) { throw "Flux exited with code $code" }
