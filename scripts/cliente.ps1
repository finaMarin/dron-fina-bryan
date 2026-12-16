Set-Location "$PSScriptRoot\.."
if (-not (Test-Path keystore\entorno.ps1)) { & "$PSScriptRoot\preparar.ps1" }
. .\keystore\entorno.ps1
.\gradlew.bat runClient --console=plain
