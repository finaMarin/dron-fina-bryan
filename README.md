# Tello Mission Control Hub

Broker en Kotlin para controlar un dron DJI Tello real o simulado. Incluye cola FIFO de pilotos, turnos con token, comunicación TCP/TLS, telemetría UDP y API REST.

## Requisitos

- JDK 17 o superior.
- Windows: usa `gradlew.bat`; Linux/macOS: usa `./gradlew`.
- Un keystore JKS local para TLS. La guía de creación está en [docs/documentacion.md](docs/documentacion.md#52-preparación-del-entorno-certificado-tls-y-usuarios).

## Preparación

Genera `keystore/broker.jks` y configura `TELLO_KEYSTORE_PASSWORD` y `TELLO_KEY_PASSWORD` en el entorno. En el repositorio se incluyen cuentas de desarrollo:

| Usuario | Contraseña |
| --- | --- |
| `pilot1` | `tello123` |
| `pilot2` | `tello123` |
| `pilot3` | `tello123` |

No uses estas credenciales con un dron real. Puedes crear cuentas adicionales con `gradlew.bat createUser -Pusername=<nombre>`.

## Ejecutar

```powershell
.\gradlew.bat test
.\gradlew.bat runBroker
```

El Broker detecta un Tello físico al arrancar; si no responde, inicia el simulador local. En una segunda terminal ejecuta `.\gradlew.bat runClient`. La API REST queda disponible en `http://localhost:8080/api/v1/queue`, `/history` y `/telemetry`.

Tareas útiles: `runClient`, `runSimulator` y `createUser`. Para configuración TLS, protocolo y pruebas manuales, consulta [la documentación técnica](docs/documentacion.md).