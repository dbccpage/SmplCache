<#
.SYNOPSIS
Run smplcache gates on a fresh, disposable WSL2 Ubuntu instance.
.DESCRIPTION
Validates the committed HEAD, exports evidence even on failure, and unregisters
only the distro imported by this invocation. Existing WSL distros/configuration
are never changed. Requires WSL2, network access, and at least 15 GiB free disk.
#>
[CmdletBinding()]
param(
    [switch]$ProbeOnly,
    [ValidateRange(1, 4)][int]$Jobs = 4,
    [ValidateRange(1, 240)][int]$TimeoutMinutes = 120
)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$runId = [Guid]::NewGuid().ToString('N')
$distro = "SmplcacheCI-$runId"
$output = Join-Path $repo ".review-results/linux-ci/$runId"
$distroPath = Join-Path $output 'distro'
$registered = $false
$daemon = $null
$runner = $null
$evidenceSaved = $false

function Invoke-Checked {
    param([string]$Program, [string[]]$Arguments)
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Program failed with exit code $LASTEXITCODE" }
}
function Convert-ToWslPath([string]$Path) {
    # Windows drive paths only; no UNC or shell metacharacter interpolation.
    if ($Path -notmatch '^([A-Za-z]):\\(.*)$') { throw "Unsupported path: $Path" }
    return '/mnt/' + $Matches[1].ToLowerInvariant() + '/' + $Matches[2].Replace('\', '/')
}
function Assert-OwnedDistro {
    $entries = Get-ChildItem 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss' | Get-ItemProperty | Where-Object DistributionName -eq $distro
    if (@($entries).Count -ne 1) { throw "Cannot verify owned distro $distro; leaving it intact." }
    $actual = [IO.Path]::GetFullPath($entries.BasePath.Replace('\\?\', '')).TrimEnd('\')
    if ($actual -ne [IO.Path]::GetFullPath($distroPath).TrimEnd('\')) { throw 'Distro ownership path mismatch; leaving it intact.' }
}

Push-Location $repo
try {
    $dirty = & git status --porcelain
    if ($LASTEXITCODE -ne 0 -or $dirty) { throw 'Commit all changes before running CI.' }
    $head = (& git rev-parse HEAD).Trim()
    if ($head -notmatch '^[0-9a-f]{40}$') { throw 'Cannot resolve HEAD.' }
    Invoke-Checked wsl.exe @('--status')
    $drive = [IO.DriveInfo]::new([IO.Path]::GetPathRoot($repo))
    if ($drive.AvailableFreeSpace -lt 15GB) { throw 'Need at least 15 GiB free disk.' }
    New-Item -ItemType Directory -Path $output | Out-Null
    $head | Set-Content (Join-Path $output 'commit.txt')
    $archive = Join-Path $output 'ubuntu.tar.gz'
    $url = 'https://cdimage.ubuntu.com/ubuntu-base/releases/24.04/release/ubuntu-base-24.04.5-base-amd64.tar.gz'
    Invoke-Checked curl.exe @('--fail', '--location', '--retry', '3', '--connect-timeout', '20', '--max-time', '300', $url, '-o', $archive)
    $expected = 'e77b6f10c2590cef872b33ee9f635a0e3fd1f57fb074c0e52b5c7f56147a0c86'
    if ((Get-FileHash $archive -Algorithm SHA256).Hash.ToLowerInvariant() -ne $expected) {
        throw 'Ubuntu archive SHA256 mismatch.'
    }
    $bundle = Join-Path $output 'source.bundle'
    Invoke-Checked git @('bundle', 'create', $bundle, 'HEAD')
    Invoke-Checked wsl.exe @('--import', $distro, $distroPath, $archive, '--version', '2')
    $registered = $true
    $linuxOutput = Convert-ToWslPath $output
    # Pass paths as arguments, not interpolated shell source.
    Invoke-Checked wsl.exe @('-d', $distro, '--exec', 'sh', '-ec', 'mkdir -p /root/source /root/bootstrap-evidence; tar --version >/dev/null')
    # Bootstrap needs source before Git is installed; git archive carries only HEAD.
    $sourceTar = Join-Path $output 'source.tar'
    Invoke-Checked git @('archive', '--format=tar', "--output=$sourceTar", 'HEAD')
    Invoke-Checked wsl.exe @('-d', $distro, '--exec', 'tar', '-xf', "$linuxOutput/source.tar", '-C', '/root/source')
    Invoke-Checked wsl.exe @('-d', $distro, '--exec', 'timeout', '--kill-after=15s', '1200s', 'bash', '-o', 'pipefail', '-c', 'bash /root/source/scripts/ci/bootstrap.sh 2>&1 | tee /root/bootstrap-evidence/bootstrap.log')
    Invoke-Checked wsl.exe @('-d', $distro, '--exec', 'git', 'clone', "$linuxOutput/source.bundle", '/root/checkout')
    Invoke-Checked wsl.exe @('-d', $distro, '--exec', 'git', '-C', '/root/checkout', 'checkout', '--detach', $head)
    $daemon = Start-Process wsl.exe -WindowStyle Hidden -PassThru -ArgumentList @('-d', $distro, '--exec', 'dockerd') -RedirectStandardOutput (Join-Path $output 'dockerd.log') -RedirectStandardError (Join-Path $output 'dockerd-errors.log')
    $ready = $false
    for ($i = 0; $i -lt 60; $i++) {
        & wsl.exe -d $distro --exec docker info *> $null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) { throw 'Docker did not become ready.' }
    $arguments = @('-d', $distro, '--exec', 'env', 'PATH=/opt/smplcache-ci-tools/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin', 'python', '/root/checkout/scripts/ci/run_linux.py', '--disposable-host', '--output', '/root/evidence', '--jobs', $Jobs)
    if ($ProbeOnly) { $arguments += '--probe-only' }
    $runner = Start-Process wsl.exe -WindowStyle Hidden -PassThru -ArgumentList $arguments -RedirectStandardOutput (Join-Path $output 'runner.log') -RedirectStandardError (Join-Path $output 'runner-errors.log')
    if (-not $runner.WaitForExit($TimeoutMinutes * 60000)) {
        throw "CI exceeded $TimeoutMinutes minutes; no pass is claimed."
    }
    if ($runner.ExitCode -ne 0) { throw "Linux CI failed with exit code $($runner.ExitCode); see $output" }
} finally {
    if ($registered) {
        try {
            if ($runner -and -not $runner.HasExited) {
                # Stop the entire owned VM on timeout/interruption before archiving.
                # Children use separate process groups; killing only wsl.exe would
                # leave tests running and their evidence changing during export.
                Assert-OwnedDistro
                Invoke-Checked wsl.exe @('--terminate', $distro)
                if (-not $runner.WaitForExit(10000)) { throw 'Runner did not stop after VM termination.' }
            }
            # Export before destroying the VM, including incomplete/failed runs.
            & wsl.exe -d $distro --exec bash -ec 'cd /root; paths=(bootstrap-evidence); if test -d evidence; then paths+=(evidence); fi; tar -czf "$1" "${paths[@]}"' export "$linuxOutput/evidence.tar.gz"
            if ($LASTEXITCODE -ne 0) { throw "Evidence export failed. Runner retained: $distro" }
            $evidenceSaved = $true
            Get-FileHash (Join-Path $output 'evidence.tar.gz') -Algorithm SHA256 | Format-List | Out-File (Join-Path $output 'evidence.sha256.txt')
        } finally {
            if ($evidenceSaved) {
                # Registry identity + exact resolved path prevents deleting another distro.
                Assert-OwnedDistro
                Invoke-Checked wsl.exe @('--terminate', $distro)
                Invoke-Checked wsl.exe @('--unregister', $distro)
                # Delete only our verified downloads; retain bundle, logs, and evidence.
                Remove-Item -LiteralPath $archive, $sourceTar
            }
        }
    }
    Pop-Location
    Write-Host "Evidence directory: $output"
}
