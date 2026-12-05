[CmdletBinding()]
param(
    [string]$ProjectRoot,
    [ValidateSet('Summary', 'Json')][string]$Format = 'Summary'
)
$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($ProjectRoot)) {
    $ProjectRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
}
$root = (Resolve-Path -LiteralPath $ProjectRoot).Path
$required = @(
    'AGENTS.md', 'docs/README.md', 'docs/planning/implementation_roadmap.md',
    'docs/planning/stack_and_rules.md', 'docs/planning/state/project-state.md',
    '.agents/skills/de-project-mentor/SKILL.md'
)
$missing = @($required | Where-Object { -not (Test-Path -LiteralPath (Join-Path $root $_) -PathType Leaf) })
$next = $null
$statePath = Join-Path $root 'docs/planning/state/project-state.md'
if (Test-Path -LiteralPath $statePath -PathType Leaf) {
    $match = [regex]::Match([IO.File]::ReadAllText($statePath), '(?m)^- Next milestone:\s*(P\d+\.\d+)')
    if ($match.Success) { $next = $match.Groups[1].Value }
}
$phase = $null
if ($next) {
    $number = [int]([regex]::Match($next, '^P(\d+)').Groups[1].Value)
    $phaseDir = Join-Path $root 'docs/planning/phases'
    if (Test-Path -LiteralPath $phaseDir -PathType Container) {
        $pattern = 'phase_' + $number.ToString('00') + '_*.md'
        $matches = @(Get-ChildItem -LiteralPath $phaseDir -File -Filter $pattern)
        if ($matches.Count -eq 1) {
            $phase = 'docs/planning/phases/' + $matches[0].Name
            $heading = '(?m)^## ' + [regex]::Escape($next) + ' '
            if (-not [regex]::IsMatch([IO.File]::ReadAllText($matches[0].FullName), $heading)) {
                $missing += 'Saved milestone heading: ' + $next
            }
        } else { $missing += 'Unique active phase for ' + $next }
    } else { $missing += 'docs/planning/phases' }
} else { $missing += 'Next milestone field in project state' }
$tools = [ordered]@{}
foreach ($name in @('git', 'uv', 'docker', 'python', 'py', 'pwsh')) {
    $command = Get-Command -Name $name -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    $tools[$name] = if ($command) { [string]$command.Source } else { $null }
}
$gitExit = $null
$gitLines = @()
if ($tools['git']) {
    $prior = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $gitLines = @(& $tools['git'] --no-optional-locks -C $root status --short --untracked-files=normal 2>&1 | ForEach-Object { [string]$_ })
        $gitExit = $LASTEXITCODE
    } finally { $ErrorActionPreference = $prior }
}
$pythonPath = $null
foreach ($candidate in @('.venv/Scripts/python.exe', '.venv/bin/python')) {
    $path = Join-Path $root $candidate
    if (Test-Path -LiteralPath $path -PathType Leaf) { $pythonPath = $path; break }
}
$pythonExit = $null
$pythonLines = @()
if ($pythonPath) {
    $prior = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $pythonLines = @(& $pythonPath --version 2>&1 | ForEach-Object { [string]$_ })
        $pythonExit = $LASTEXITCODE
    } finally { $ErrorActionPreference = $prior }
}
$runtimeStatus = if (-not $pythonPath) { 'NOT_PRESENT' } elseif ($pythonExit -eq 0) { 'PROBE_OK_NOT_TESTED' } else { 'UNAVAILABLE' }
$report = [ordered]@{
    checked_at_utc = [DateTime]::UtcNow.ToString('o')
    project_root = $root
    inspection_status = if ($missing.Count -eq 0) { 'COMPLETE' } else { 'INCOMPLETE' }
    missing_inputs = @($missing)
    saved_next_milestone = $next
    active_phase = $phase
    tool_paths = $tools
    git_status_exit_code = $gitExit
    git_status_lines = @($gitLines)
    venv_probe = [ordered]@{ status = $runtimeStatus; executable = $pythonPath; exit_code = $pythonExit; output = @($pythonLines) }
    interpretation = 'Read-only inspection, not milestone acceptance. Reconcile saved status with code and tests. No installs, builds, API calls or status writes were performed.'
}
if ($Format -eq 'Json') { $report | ConvertTo-Json -Depth 6 }
else {
    Write-Output ('Inspection: ' + $report.inspection_status)
    Write-Output ('Saved next milestone: ' + $next)
    Write-Output ('Active phase: ' + $phase)
    Write-Output ('Virtual environment probe: ' + $runtimeStatus)
    Write-Output ('Git status exit: ' + $gitExit)
    foreach ($line in $gitLines) { Write-Output $line }
    foreach ($item in $missing) { Write-Output ('MISSING: ' + $item) }
    Write-Output $report.interpretation
}
if ($missing.Count -gt 0) { exit 1 }
exit 0
