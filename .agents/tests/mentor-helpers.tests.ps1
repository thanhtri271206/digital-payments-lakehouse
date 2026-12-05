[CmdletBinding()]
param(
    [string]$ProjectRoot,
    [string]$AgentKitRoot
)
$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($ProjectRoot)) {
    $ProjectRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
}
if ([string]::IsNullOrWhiteSpace($AgentKitRoot)) { $AgentKitRoot = $ProjectRoot }
$root = (Resolve-Path -LiteralPath $ProjectRoot).Path
$kit = (Resolve-Path -LiteralPath $AgentKitRoot).Path
$fixture = [IO.Path]::GetFullPath((Join-Path $root ('.tmp/mentor-tests-' + [Guid]::NewGuid().ToString('N'))))
$tempPrefix = [IO.Path]::GetFullPath((Join-Path $root '.tmp')) + [IO.Path]::DirectorySeparatorChar
if (-not $fixture.StartsWith($tempPrefix, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Fixture must remain under the project .tmp directory'
}
[IO.Directory]::CreateDirectory($fixture) | Out-Null
foreach ($name in @('README.md', 'AGENTS.md', 'pyproject.toml', 'uv.lock')) {
    Copy-Item -LiteralPath (Join-Path $root $name) -Destination (Join-Path $fixture $name)
}
foreach ($name in @('docs', 'src', 'tests', 'docker', 'config', '.github')) {
    Copy-Item -LiteralPath (Join-Path $root $name) -Destination (Join-Path $fixture $name) -Recurse
}
Copy-Item -LiteralPath (Join-Path $kit '.agents') -Destination (Join-Path $fixture '.agents') -Recurse
$git = Get-Command git -CommandType Application -ErrorAction Stop | Select-Object -First 1
& $git.Source --no-optional-locks -C $fixture init --quiet
if ($LASTEXITCODE -ne 0) { throw 'Unable to create isolated git fixture' }
$shell = (Get-Process -Id $PID).Path
$start = Join-Path $fixture '.agents/scripts/session-start.ps1'
$check = Join-Path $fixture '.agents/scripts/check-docs.ps1'
$state = Join-Path $fixture 'docs/planning/state/project-state.md'
$readme = Join-Path $fixture 'README.md'
$phase = Join-Path $fixture 'docs/planning/phases/phase_00_baseline.md'
$utf8 = New-Object Text.UTF8Encoding($false)
$passed = 0
function Invoke-Helper([string]$script, [switch]$Json, [switch]$UseDefaultRoot) {
    $arguments = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', $script)
    if (-not $UseDefaultRoot) { $arguments += @('-ProjectRoot', $fixture) }
    if ($Json) { $arguments += @('-Format', 'Json') }
    $prior = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $lines = @(& $shell @arguments 2>&1 | ForEach-Object { [string]$_ })
        $code = $LASTEXITCODE
    } finally { $ErrorActionPreference = $prior }
    return [PSCustomObject]@{ Exit = $code; Output = ($lines -join "`n") }
}
function Assert-Case([bool]$condition, [string]$name, [string]$details) {
    if (-not $condition) { throw ('FAIL: ' + $name + "`n" + $details) }
    $script:passed++
    Write-Output ('PASS: ' + $name)
}
function Content-Manifest {
    $items = @(Get-ChildItem -LiteralPath $fixture -Recurse -File | Sort-Object FullName)
    return (($items | ForEach-Object { $_.FullName + ':' + (Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash }) -join "`n")
}
$before = Content-Manifest
$result = Invoke-Helper $start -Json -UseDefaultRoot
$report = $result.Output | ConvertFrom-Json
Assert-Case ($result.Exit -eq 0 -and $report.inspection_status -eq 'COMPLETE' -and $report.saved_next_milestone -eq 'P1.1' -and $report.venv_probe.status -eq 'NOT_PRESENT') 'Valid state resolves phase without inventing a healthy runtime' $result.Output
$after = Content-Manifest
Assert-Case ($before -ceq $after) 'Startup inspection leaves fixture content unchanged' ''
$stateText = [IO.File]::ReadAllText($state)
try {
    [IO.File]::Move($state, $state + '.fixture-backup')
    $result = Invoke-Helper $start -Json
    $report = $result.Output | ConvertFrom-Json
    Assert-Case ($result.Exit -ne 0 -and $report.inspection_status -eq 'INCOMPLETE') 'Missing state fails explicitly' $result.Output
} finally {
    if (Test-Path -LiteralPath ($state + '.fixture-backup')) { [IO.File]::Move($state + '.fixture-backup', $state) }
}
try {
    [IO.File]::WriteAllText($state, $stateText.Replace('- Next milestone: P1.1', '- Next milestone: P1.999'), $utf8)
    $result = Invoke-Helper $start -Json
    Assert-Case ($result.Exit -ne 0 -and $result.Output.Contains('Saved milestone heading: P1.999')) 'Stale milestone is not silently advanced or accepted' $result.Output
} finally { [IO.File]::WriteAllText($state, $stateText, $utf8) }
$result = Invoke-Helper $check -UseDefaultRoot
Assert-Case ($result.Exit -eq 0 -and $result.Output.Contains('Reference/structure errors: 0')) 'Reorganized documentation and skill references resolve' $result.Output
$readmeText = [IO.File]::ReadAllText($readme)
try {
    [IO.File]::WriteAllText($readme, $readmeText + "`n[Injected missing evidence](missing-evidence.md)`n", $utf8)
    $result = Invoke-Helper $check
    Assert-Case ($result.Exit -ne 0 -and $result.Output.Contains('missing-evidence.md')) 'Broken local link causes a nonzero check' $result.Output
} finally { [IO.File]::WriteAllText($readme, $readmeText, $utf8) }
$phaseText = [IO.File]::ReadAllText($phase)
try {
    [IO.File]::WriteAllText($phase, $phaseText + "`n## P1.1 - injected duplicate`n", $utf8)
    $result = Invoke-Helper $check
    Assert-Case ($result.Exit -ne 0 -and $result.Output.Contains('Duplicate milestone ID: P1.1')) 'Duplicate milestone identity causes a nonzero check' $result.Output
} finally { [IO.File]::WriteAllText($phase, $phaseText, $utf8) }
Write-Output ('Behavior cases passed: ' + $passed)
Write-Output ('Fixture retained under ignored path: ' + $fixture)
Write-Output 'These checks validate mentor helpers, not the application pipeline or live model.'
