[CmdletBinding()]
param([string]$ProjectRoot)
$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($ProjectRoot)) {
    $ProjectRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
}
$root = (Resolve-Path -LiteralPath $ProjectRoot).Path
$files = @()
foreach ($file in @('README.md', 'AGENTS.md')) {
    $path = Join-Path $root $file
    if (Test-Path -LiteralPath $path -PathType Leaf) { $files += Get-Item -LiteralPath $path }
}
foreach ($folder in @('docs', '.agents')) {
    $path = Join-Path $root $folder
    if (Test-Path -LiteralPath $path -PathType Container) {
        $files += @(Get-ChildItem -LiteralPath $path -Recurse -File -Filter '*.md')
    }
}
$errors = @()
$linkCount = 0
foreach ($file in $files) {
    $text = [IO.File]::ReadAllText($file.FullName)
    foreach ($match in [regex]::Matches($text, '\]\((?<target>[^)\r\n]+)\)')) {
        $target = $match.Groups['target'].Value.Trim()
        if ($target -match '^file:') { $errors += 'Nonportable file URI in ' + $file.FullName + ': ' + $target; continue }
        if ($target -match '^(?:[A-Za-z][A-Za-z0-9+.-]*:|#)') { continue }
        $parts = $target -split '#', 2
        $local = [Uri]::UnescapeDataString($parts[0].Trim('<', '>'))
        if (-not $local) { continue }
        $linkCount++
        $resolved = [IO.Path]::GetFullPath((Join-Path $file.DirectoryName $local))
        if (-not (Test-Path -LiteralPath $resolved)) {
            $errors += $file.FullName + ' -> ' + $target
        }
    }
}
$phaseDir = Join-Path $root 'docs/planning/phases'
$phaseFiles = @()
$ids = @()
if (Test-Path -LiteralPath $phaseDir -PathType Container) {
    $phaseFiles = @(Get-ChildItem -LiteralPath $phaseDir -File -Filter 'phase_*.md')
    foreach ($file in $phaseFiles) {
        foreach ($match in [regex]::Matches([IO.File]::ReadAllText($file.FullName), '(?m)^## (P\d+\.\d+) ')) {
            $ids += $match.Groups[1].Value
        }
    }
}
if ($phaseFiles.Count -eq 0) { $errors += 'No execution phase files found' }
foreach ($duplicate in @($ids | Group-Object | Where-Object { $_.Count -gt 1 })) {
    $errors += 'Duplicate milestone ID: ' + $duplicate.Name
}
$skillPath = Join-Path $root '.agents/skills/de-project-mentor/SKILL.md'
if (Test-Path -LiteralPath $skillPath -PathType Leaf) {
    $skill = [IO.File]::ReadAllText($skillPath)
    if ($skill -notmatch '(?s)^---\r?\nname: de-project-mentor\r?\ndescription: [^\r\n]+\r?\n---') {
        $errors += 'Mentor skill frontmatter/name/description are invalid'
    }
} else { $errors += 'Mentor SKILL.md is missing' }
Write-Output ('Markdown files checked: ' + $files.Count)
Write-Output ('Local links checked: ' + $linkCount)
Write-Output ('Phase files: ' + $phaseFiles.Count + '; unique milestones: ' + @($ids | Select-Object -Unique).Count)
Write-Output ('Reference/structure errors: ' + $errors.Count)
foreach ($item in $errors) { Write-Output ('ERROR: ' + $item) }
if ($errors.Count -gt 0) { exit 1 }
exit 0
