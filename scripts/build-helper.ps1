# Build the Chrome/Edge MV3 helper zip into static/login-helper.zip
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
$out = Join-Path (Get-Location) "static\login-helper.zip"
Remove-Item -LiteralPath $out -ErrorAction SilentlyContinue
Compress-Archive -Path "login-helper\*" -DestinationPath $out
Write-Host "built static/login-helper.zip"
