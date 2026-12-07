# Build bitcruncher for Windows and package it as dist\bitcruncher-<version>-windows-x64.zip
#
# Needs: Rust (MSVC toolchain) and the "Desktop development with C++" workload of the
# Visual Studio Build Tools. Run from any directory:
#
#     powershell -ExecutionPolicy Bypass -File scripts\bundle.ps1
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')

$version = (Select-String -Path Cargo.toml -Pattern '^version = "(.*)"' | Select-Object -First 1).Matches[0].Groups[1].Value
$out = 'dist\bitcruncher'

cargo build --release
if ($LASTEXITCODE -ne 0) { throw 'cargo build failed' }

if (Test-Path $out) { Remove-Item -Recurse -Force $out }
New-Item -ItemType Directory -Force $out | Out-Null
Copy-Item target\release\bitcruncher.exe $out\
Copy-Item README.md $out\

$zip = "dist\bitcruncher-$version-windows-x64.zip"
if (Test-Path $zip) { Remove-Item -Force $zip }
Compress-Archive -Path "$out\*" -DestinationPath $zip

$size = '{0:N1} MB' -f ((Get-Item "$out\bitcruncher.exe").Length / 1MB)
Write-Host "Built $out\bitcruncher.exe ($size) and $zip"
