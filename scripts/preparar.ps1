# Crea el certificado TLS del broker y el truststore del cliente (solo para pruebas en local).
$ErrorActionPreference = 'Stop'
Set-Location "$PSScriptRoot\.."
if (Test-Path keystore\entorno.ps1) { Write-Host 'Ya está preparado (keystore\entorno.ps1 existe).'; exit 0 }

New-Item -ItemType Directory -Force keystore | Out-Null
$password = -join ((48..57) + (65..90) + (97..122) | Get-Random -Count 24 | ForEach-Object { [char]$_ })
$env:TELLO_KEYSTORE_PASSWORD = $password
$env:TELLO_KEY_PASSWORD = $password
$env:TELLO_TRUSTSTORE_PASSWORD = $password

keytool -genkeypair -alias tello-broker -keyalg RSA -keysize 3072 -sigalg SHA256withRSA `
  -validity 365 -storetype JKS -keystore keystore\broker.jks `
  -storepass:env TELLO_KEYSTORE_PASSWORD -keypass:env TELLO_KEY_PASSWORD `
  -dname "CN=localhost, OU=DAM, O=Tello Mission Control Hub, C=ES" `
  -ext "SAN=dns:localhost,ip:127.0.0.1"
if ($LASTEXITCODE -ne 0) { throw 'keytool no ha podido crear el certificado' }

keytool -exportcert -rfc -alias tello-broker -keystore keystore\broker.jks `
  -storepass:env TELLO_KEYSTORE_PASSWORD -file keystore\broker.cer
if ($LASTEXITCODE -ne 0) { throw 'keytool no ha podido exportar el certificado' }

keytool -importcert -noprompt -alias tello-broker -file keystore\broker.cer `
  -storetype JKS -keystore keystore\client-truststore.jks -storepass:env TELLO_TRUSTSTORE_PASSWORD
if ($LASTEXITCODE -ne 0) { throw 'keytool no ha podido crear el truststore' }

@"
`$env:TELLO_KEYSTORE_PASSWORD = '$password'
`$env:TELLO_KEY_PASSWORD = '$password'
`$env:TELLO_TRUSTSTORE_PASSWORD = '$password'
`$env:TELLO_TRUSTSTORE_PATH = 'keystore\client-truststore.jks'
"@ | Set-Content -Encoding ASCII keystore\entorno.ps1
Write-Host 'Listo. Ya puedes arrancar broker.bat y cliente.bat.'
