param(
    [string]$Version = "dev",
    [string]$Commit = "",
    [string]$OutDir = "dist"
)

$ErrorActionPreference = "Stop"

$WintunVersion = "0.14.1"
$WintunUrl = "https://www.wintun.net/builds/wintun-$WintunVersion.zip"
$WintunZipSha256 = "07c256185d6ee3652e09fa55c0b673e2624b565e02c4b9091c79ca7d2f24ef51"
$WintunDllSha256 = "e5da8447dc2c320edc0fc52fa01885c103de8c118481f683643cacc3220dafce"

# Derive numeric x.y.z.0 version for Windows PE RT_VERSION and Inno Setup
$NumericVersion = "0.0.0"
if ($Version -match "^v?(\d+\.\d+\.\d+)") {
    $NumericVersion = $Matches[1]
}
$WinFileVersion = "$NumericVersion.0"

$RepoRoot = (Get-Location).Path
$OutAbs = Join-Path $RepoRoot $OutDir
$WorkDir = Join-Path $OutAbs "win-work"
$StageDir = Join-Path $WorkDir "stage"
$WintunDir = Join-Path $WorkDir "wintun"

New-Item -ItemType Directory -Force -Path $OutAbs, $WorkDir, $StageDir, $WintunDir | Out-Null

Write-Host "==> Downloading official Wintun $WintunVersion..."
$WintunZip = Join-Path $WorkDir "wintun-$WintunVersion.zip"
Invoke-WebRequest -Uri $WintunUrl -OutFile $WintunZip -UseBasicParsing

$ActualZipHash = (Get-FileHash -Path $WintunZip -Algorithm SHA256).Hash.ToLowerInvariant()
if ($ActualZipHash -ne $WintunZipSha256) {
    throw "Wintun zip SHA-256 mismatch! Expected $WintunZipSha256, got $ActualZipHash"
}

Expand-Archive -Path $WintunZip -DestinationPath $WintunDir -Force
$WintunDllSrc = Join-Path $WintunDir "wintun\bin\amd64\wintun.dll"
$WintunLicSrc = Join-Path $WintunDir "wintun\LICENSE.txt"

$ActualDllHash = (Get-FileHash -Path $WintunDllSrc -Algorithm SHA256).Hash.ToLowerInvariant()
if ($ActualDllHash -ne $WintunDllSha256) {
    throw "wintun.dll (amd64) SHA-256 mismatch! Expected $WintunDllSha256, got $ActualDllHash"
}
Write-Host "==> Verified official Wintun $WintunVersion amd64 DLL (SHA-256 OK)"

Write-Host "==> Embedding Windows icon, UAC requireAdministrator manifest, and version info..."
go run github.com/tc-hib/go-winres@v0.3.3 make `
    --in (Join-Path $RepoRoot "deploy\windows\winres.json") `
    --out (Join-Path $RepoRoot "cmd\gui\rsrc") `
    --arch amd64 `
    --product-version $WinFileVersion `
    --file-version $WinFileVersion
if ($LASTEXITCODE -ne 0) { throw "go-winres failed" }

$BaseLdflags = "-s -w -X github.com/ljyloi/lanparty/internal/version.Version=$Version"
if ($Commit -ne "") {
    $BaseLdflags = "$BaseLdflags -X github.com/ljyloi/lanparty/internal/version.Commit=$Commit"
}

$env:CGO_ENABLED = "0"
$env:GOOS = "windows"
$env:GOARCH = "amd64"

Write-Host "==> Building Windows amd64 binaries (Version=$Version)..."
go build -trimpath -ldflags $BaseLdflags -o (Join-Path $WorkDir "lanparty-server.exe") ./cmd/server
if ($LASTEXITCODE -ne 0) { throw "build lanparty-server.exe failed" }

go build -trimpath -ldflags $BaseLdflags -o (Join-Path $StageDir "lanparty-agent.exe") ./cmd/agent
if ($LASTEXITCODE -ne 0) { throw "build lanparty-agent.exe failed" }

go build -tags production -trimpath -ldflags "-H=windowsgui $BaseLdflags" -o (Join-Path $StageDir "lanparty-gui.exe") ./cmd/gui
if ($LASTEXITCODE -ne 0) { throw "build lanparty-gui.exe failed" }

# Clean up generated .syso from source tree after compiling
Remove-Item -Force -ErrorAction SilentlyContinue (Join-Path $RepoRoot "cmd\gui\rsrc_windows_amd64.syso")

Copy-Item $WintunDllSrc (Join-Path $StageDir "wintun.dll") -Force
Copy-Item $WintunLicSrc (Join-Path $StageDir "WINTUN-LICENSE.txt") -Force
Copy-Item (Join-Path $RepoRoot "deploy\windows\THIRD_PARTY_LICENSES.txt") (Join-Path $StageDir "THIRD_PARTY_LICENSES.txt") -Force

Write-Host "==> Creating portable zip archives (with bundled wintun.dll)..."
Compress-Archive -Path (Join-Path $WorkDir "lanparty-server.exe") `
    -DestinationPath (Join-Path $OutAbs "lanparty-server-windows-amd64.zip") -Force

Compress-Archive -Path @(
    (Join-Path $StageDir "lanparty-agent.exe"),
    (Join-Path $StageDir "wintun.dll"),
    (Join-Path $StageDir "WINTUN-LICENSE.txt"),
    (Join-Path $StageDir "THIRD_PARTY_LICENSES.txt")
) -DestinationPath (Join-Path $OutAbs "lanparty-agent-windows-amd64.zip") -Force

Compress-Archive -Path @(
    (Join-Path $StageDir "lanparty-gui.exe"),
    (Join-Path $StageDir "wintun.dll"),
    (Join-Path $StageDir "WINTUN-LICENSE.txt"),
    (Join-Path $StageDir "THIRD_PARTY_LICENSES.txt")
) -DestinationPath (Join-Path $OutAbs "lanparty-gui-windows-amd64.zip") -Force

Write-Host "==> Building Windows Setup installer via Inno Setup..."
$Iscc = Get-Command iscc -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source
if (-not $Iscc) {
    $DefaultIscc = "C:\Program Files (x86)\Inno Setup 6\ISCC.exe"
    if (Test-Path $DefaultIscc) {
        $Iscc = $DefaultIscc
    }
}
if (-not $Iscc) {
    throw "Inno Setup compiler (ISCC.exe) not found. Install Inno Setup 6 first."
}

& $Iscc "/DAppVersion=$NumericVersion" "/DStageDir=$StageDir" "/DOutputDir=$OutAbs" (Join-Path $RepoRoot "deploy\windows\installer.iss")
if ($LASTEXITCODE -ne 0) { throw "ISCC installer build failed" }

Remove-Item -Recurse -Force $WorkDir
Get-ChildItem $OutAbs | Format-Table Name, Length -AutoSize
