# Tello Mission Control Hub

Práctica de M0490 (Programació de Serveis i Processos). Un broker en Kotlin reparte por turnos el control de un DJI Tello (real o simulado) entre varios clientes conectados por TLS, y publica el estado en una API REST.

La documentación técnica está en [`docs/documentacion.md`](docs/documentacion.md) y el contrato de la API en [`docs/openapi.yaml`](docs/openapi.yaml).

## Dependencias

| Dependencia | Versión | Para qué |
| --- | --- | --- |
| JDK | 17 o superior | Ejecutar Gradle. El código se compila con la toolchain de Java 17 (Gradle la descarga si no está). |
| Gradle | 9.8.2 | Incluido con el wrapper, no hay que instalarlo. |
| Kotlin (plugin `org.jetbrains.kotlin.jvm`) | 2.4.21 | Compilador y librería estándar. |
| `org.jetbrains.kotlinx:kotlinx-coroutines-core` | 1.11.0 | Corrutinas, `Mutex`, `SharedFlow` y `Channel`. |
| `org.jetbrains.kotlin:kotlin-test` (JUnit 5) | 2.4.21 | Solo para los tests. |
| `org.gradle.toolchains.foojay-resolver-convention` | 1.0.0 | Descarga la toolchain de Java si hace falta. |

El resto (`SSLServerSocket`, `DatagramSocket`, `HttpServer`, `ProcessBuilder`, `MessageDigest`) es del propio JDK.

## Puesta en marcha

```bash
# 1. Certificado del broker (ver apartado 5.2 de la documentación)
# 2. Usuarios: pilot1, pilot2 y pilot3 ya vienen en config/users.db (contraseña tello123, solo para pruebas).
#    Para crear otro:
./gradlew createUser -Pusername=pilot4

# 3. Broker (detecta el Tello en 192.168.10.1 o lanza el simulador)
./gradlew runBroker

# 4. Clientes, cada uno en su terminal
./gradlew runClient
```

En Windows, `gradlew.bat` en lugar de `./gradlew`.

### Atajo en Windows

La carpeta `scripts/` trae lanzadores que no necesitan tocar la política de ejecución de PowerShell:

1. `scripts\preparar.bat` genera el certificado TLS y el truststore en `keystore/` con una contraseña aleatoria (se guarda en `keystore\entorno.ps1`, que no se sube). Los otros dos lo ejecutan solos si falta.
2. `scripts\broker.bat` arranca el broker. Si el PC está en la red Wi-Fi del Tello lo detecta; si no, usa el simulador.
3. `scripts\cliente.bat` abre el cliente de consola (`pilot1` / `tello123`).

| Tarea | Qué hace |
| --- | --- |
| `runBroker` | Broker: TLS en el puerto 9000, REST en 8080, UDP 8889/8890 con el dron |
| `runClient` | Cliente de consola (`--args="host puerto"`, por defecto `localhost 9000`) |
| `runSimulator` | Solo el simulador del Tello |
| `createUser` | Añade un usuario a `config/users.db` (`-Pusername=<nombre>`) |
| `test` | Tests de la cola de turnos, watchdog, gateway UDP, protocolo y contraseñas |

## Estructura

```
src/main/kotlin/com/tello/hub/
├── broker/
│   ├── BrokerMain.kt
│   ├── api/        API REST (HttpServer)
│   ├── core/       cola de turnos, watchdog y telemetría
│   ├── process/    detección del dron y gestión del simulador
│   ├── security/   hash de contraseñas, contexto TLS y alta de usuarios
│   ├── tcp/        servidor TLS y sesiones de cliente
│   └── udp/        comunicación con el dron
├── client/         cliente de consola
├── shared/         modelos e interfaces comunes
└── simulator/      simulador UDP del Tello
```

Autores: Fina Marín y Bryan Gandillo.
