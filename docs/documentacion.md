# Tello Mission Control Hub (M0490)
**Documentación Técnica del Proyecto**

* **Módulo:** 0490 – Programación de Servicios y Procesos
* **Tecnologías:** Kotlin (Coroutines), TCP/TLS (`SSLSocket`), UDP (`DatagramSocket`), HTTP (`HttpServer`), `ProcessBuilder`

---

## 1. Arquitectura del Sistema

El sistema sigue una arquitectura centralizada **Cliente-Broker-Dron** desarrollada en Kotlin. El **Servidor Central Broker** actúa como intermediario único para coordinar el acceso concurrente de múltiples usuarios al dron DJI Tello (físico o simulado), el cual solo admite un flujo de control UDP en el puerto `8889`.

### 1.1. Diagrama de Procesos y Red

```mermaid
flowchart LR
    subgraph Clientes ["Aplicaciones Cliente (Kotlin)"]
        C1["Cliente 1 (Piloto Activo)"]
        C2["Cliente 2 (Observador)"]
        WEB["Monitor Web / Curl"]
    end

    subgraph Broker ["Servidor Central Broker (JVM - Kotlin)"]
        TCP["SSLServerSocket\n(TCP/TLS :9000)"]
        HTTP["HttpServer\n(HTTP :8080)"]
        CORE["Gestor de Cola FIFO\n(Mutex + Watchdog + SharedFlow)"]
        PROC["Auto-detección &\nProcessBuilder"]
    end

    subgraph Dron ["Hardware / Simulador"]
        REAL["DJI Tello Real\n(192.168.10.1)"]
        SIM["Simulador UDP Local\n(Proceso Hijo)"]
    end

    C1 <-->|"TCP/TLS (Comandos + Token + Telemetría)"| TCP
    C2 <-->|"TCP/TLS (Cola + Telemetría)"| TCP
    WEB <-->|"GET /api/v1/*"| HTTP

    TCP <--> CORE
    HTTP <--> CORE
    PROC -.->|"Lanza si no hay dron real"| SIM

    CORE -->|"UDP :8889 (Órdenes)"| REAL
    REAL -->|"UDP :8890 (Telemetría)"| CORE
    CORE -->|"UDP :8889 (Órdenes)"| SIM
    SIM -->|"UDP :8890 (Telemetría)"| CORE
```

### 1.2. Arquitectura de Corrutines y Concurrencia

Dentro del proceso principal de la JVM, el Broker divide su ejecución en corrutinas desacopladas sobre `Dispatchers.IO`:

```mermaid
flowchart TD
    MAIN["Main CoroutineScope"]
    MAIN --> C_UDP_IN["Corrutina Receptor UDP :8890\n(Escucha continua de telemetría)"]
    MAIN --> C_TCP["Corrutina Aceptador SSLServerSocket :9000"]
    MAIN --> C_HTTP["HttpServer Executor\n(Consultas REST GET)"]

    C_UDP_IN -->|"emit(trama)"| SF["MutableSharedFlow<Telemetry>\n(Difusión sin bloqueos)"]
    C_TCP -->|"Lanza 1 por cliente"| C_CLIENT["Corrutina Sesión Cliente"]

    C_CLIENT <-->|"lock() / unlock()"| MUTEX["Mutex + Cola FIFO\n(Estado compartido)"]
    SF -->|"collect()"| C_CLIENT

    MUTEX -->|"Al asignar turno"| WD["Corrutina Watchdog\n(Timeout 60s + Detección caída)"]
    WD -->|"Si expira o cae"| LAND["Envía 'land' UDP :8889\ny revoca Token"]
```

---

## 2. Especificación OpenAPI (API-First)

Antes de implementar el servidor HTTP integrado (`com.sun.net.httpserver.HttpServer`), se definió el contrato formal de la API REST en formato OpenAPI 3.0.3 (`docs/openapi.yaml`) para supervisar el estado del sistema sin cifrado TLS en el puerto `8080`.

```yaml
openapi: 3.0.3
info:
  title: Tello Mission Control Hub API
  version: 1.0.0
  description: API REST de supervisión para consultar la cola FIFO, el historial de órdenes y la telemetría del dron DJI Tello.
servers:
  - url: http://localhost:8080
    description: Servidor HTTP integrado en el Broker (HTTP plano)

paths:
  /api/v1/queue:
    get:
      summary: Estado actual de la cola de turnos
      description: Retorna el piloto activo actual y el listado ordenado de usuarios esperando en la cola FIFO.
      responses:
        '200':
          description: Estado de la cola obtenido correctamente
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/QueueStatus'

  /api/v1/history:
    get:
      summary: Historial de órdenes ejecutadas
      description: Registro cronológico de comandos enviados al dron, marcas de tiempo e identificadores.
      responses:
        '200':
          description: Listado cronológico de órdenes
          content:
            application/json:
              schema:
                type: array
                items:
                  $ref: '#/components/schemas/HistoryEntry'

  /api/v1/telemetry:
    get:
      summary: Última telemetría del dron
      description: Última captura de estado recibida por UDP 8890 (batería, altura, temperaturas y velocidad).
      responses:
        '200':
          description: Datos de telemetría más recientes
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/TelemetryData'

components:
  schemas:
    QueueStatus:
      type: object
      required:
        - activePilot
        - waitingQueue
      properties:
        activePilot:
          type: object
          nullable: true
          description: Usuario que posee actualmente el token UUID de control (null si el dron está libre).
          properties:
            username:
              type: string
              example: "pilot1"
            remainingSeconds:
              type: integer
              example: 42
        waitingQueue:
          type: array
          description: Lista ordenada de usuarios en espera (FIFO).
          items:
            type: string
          example: ["pilot2", "pilot3"]

    HistoryEntry:
      type: object
      required:
        - id
        - timestamp
        - username
        - command
      properties:
        id:
          type: integer
          example: 1
        timestamp:
          type: string
          format: date-time
          example: "2026-12-04T15:20:00Z"
        username:
          type: string
          example: "pilot1"
        command:
          type: string
          example: "takeoff"

    TelemetryData:
      type: object
      required:
        - battery
        - altitude
        - temperatures
        - speed
      properties:
        battery:
          type: integer
          description: Porcentaje de batería (%)
          example: 85
        altitude:
          type: integer
          description: Altura respecto al punto de despegue (cm)
          example: 120
        temperatures:
          type: object
          description: Temperaturas mínima y máxima registradas (°C)
          required:
            - low
            - high
          properties:
            low:
              type: integer
              example: 41
            high:
              type: integer
              example: 44
        speed:
          type: object
          description: Velocidad en los ejes X, Y, Z (cm/s)
          required:
            - x
            - y
            - z
          properties:
            x:
              type: integer
              example: 0
            y:
              type: integer
              example: 10
            z:
              type: integer
              example: 0
```

---

## 3. Especificación del Protocolo de Comunicación

### 3.1. Canal Seguro Cliente ↔ Broker (TCP/TLS - Puerto `9000`)

La comunicación sobre `SSLSocket` utiliza mensajes UTF-8 delimitados por una línea (`\n`). El primer mensaje del cliente debe ser `AUTH:user=<usuario>;pass=<clave>`. Tras autenticarlo, el servidor lo registra automáticamente con `TurnController.enqueueClient`; no hay un mensaje `REQUEST_TURN` en el cliente actual. Las contraseñas y tokens solo viajan dentro de TLS.

| Dirección | Mensaje | Descripción |
| :--- | :--- | :--- |
| Cliente → Broker | `AUTH:user=<usuario>;pass=<clave>` | Solicitud inicial de autenticación tras establecer el handshake TLS. |
| Broker → Cliente | `AUTH_OK` / `AUTH_ERR:<motivo>` | Confirmación o rechazo tras verificar el hash `SHA-256 + salt`. |
| Broker → Cliente | `QUEUE_POS:<posición>` | Notifica al cliente en rol **Observador** su posición en la cola FIFO. |
| Broker → Cliente | `TURN_GRANTED;TOKEN:<uuid>;TIMEOUT:60` | Otorga el rol de **Piloto Activo**, entrega el token UUID y activa el temporizador de 60s. |
| Cliente → Broker | `COMMAND:<orden>;TOKEN:<uuid>` | Envía una instrucción de vuelo (ej. `takeoff`, `up 30`, `land`). |
| Broker → Cliente | `CMD_OK:<resp>` / `CMD_ERR:<motivo>` | Respuesta del dron (`ok`/`error`) o rechazo por token inválido/expirado. |
| Cliente → Broker | `RELEASE;TOKEN:<uuid>` | Liberación voluntaria del turno antes de agotar los 60 segundos. |
| Broker → Cliente | `RELEASE_OK` / `RELEASE_ERR:<motivo>` | Resultado de la solicitud de liberación. |
| Broker → Cliente | `TURN_REVOKED:<motivo>` | Notifica la pérdida del control por expiración (`TIMEOUT`) o liberación (`RELEASED`). |
| Broker → Cliente | `TELEMETRY:<datos>` | Difusión continua de telemetría hacia todos los clientes autenticados. |

`TcpBrokerServer` crea una sesión por conexión. `ClientSession` usa las interfaces compartidas `TurnController` y `TelemetryProvider`; la cola, la validación del token, el envío UDP y el `SharedFlow` siguen siendo responsabilidad de los componentes comunes, no de la capa TCP.

### 3.2. Canales Dron / Simulador ↔ Broker (UDP)

* **Puerto UDP `8889` (Control):** El Broker envía cadenas ASCII estándar del SDK de DJI Tello (`command`, `takeoff`, `land`, `forward 50`, etc.) a la IP `192.168.10.1` (Modo Real) o `127.0.0.1` (Modo Simulación) y espera confirmación (`ok` / `error`).
* **Puerto UDP `8890` (Telemetría):** El Broker mantiene un `DatagramSocket` escuchando paquetes de estado emitidos periódicamente por el dron con el formato `pitch:%d;roll:%d;yaw:%d;vgx:%d;vgy:%d;vgz:%d;templ:%d;temph:%d;tof:%d;h:%d;bat:%d;...`.

---

## 4. Justificación de Decisiones Técnicas

### 4.1. Gestión de Procesos y Auto-detección (RA1)
* **Detección de hardware:** Al arrancar, el Broker envía el comando `command` por UDP `8889` a `192.168.10.1` con un `soTimeout` de `1500 ms`. Si recibe `ok`, opera en *Modo Real*. Si salta `SocketTimeoutException`, inicia el simulador local en *Modo Simulación*.
* **Prevención de procesos zombi y bloqueos:** `SimulatorManager` inicia el simulador mediante `ProcessBuilder` y drena `stdout` y `stderr` simultáneamente en hilos dedicados para evitar que se llenen los búferes del proceso hijo. Un `Runtime.getRuntime().addShutdownHook(...)` detiene el proceso, espera su finalización y fuerza su cierre si excede el tiempo límite.

### 4.2. Concurrencia y Sincronización (RA2)
* **Exclusión mutua con `Mutex`:** La cola FIFO de clientes y la asignación del piloto activo son recursos compartidos consultados y modificados simultáneamente por las corrutinas de sesión TCP, el *watchdog* y el servidor HTTP. El uso de `kotlinx.coroutines.sync.Mutex` garantiza operaciones atómicas (`mutex.withLock { ... }`) sin bloquear hilos del sistema operativo (a diferencia de `synchronized`). El envío UDP usa un mutex separado para que una respuesta lenta no retenga el bloqueo del estado ni frene la API REST.
* **Difusión con `SharedFlow`:** Para enviar la telemetría recibida en UDP `8890` a múltiples clientes conectados sin que un cliente lento bloquee la recepción de paquetes, se emplea un `MutableSharedFlow` con `replay = 1`, `extraBufferCapacity = 64` y `BufferOverflow.DROP_OLDEST`. Cada cliente observa este flujo de manera independiente.
* **Watchdog de seguridad:** Al conceder un turno se lanza una corrutina supervisora con `delay(60_000L)`. Si el tiempo expira sin que el piloto libere el turno, o si la lectura TCP del piloto devuelve `null` / lanza `IOException` (desconexión abrupta), el *watchdog* revoca el token UUID, envía automáticamente la orden de emergencia `land` al dron y promueve al siguiente cliente de la cola.

### 4.3. Seguridad y Control de Acceso (RA5)
* **Almacenamiento de credenciales:** `PasswordHasher` genera un salt aleatorio de 16 bytes por cuenta y calcula `SHA-256(salt || UTF-8(password))`. El fichero local `config/users.db` usa `username:saltHex:hashSha256Hex`; no contiene contraseñas en claro ni cuentas predefinidas. La validación decodifica el formato y compara el resumen con `MessageDigest.isEqual`.
* **Limitación del hash:** SHA-256 con salt cumple el requisito académico, pero no es una función de derivación de contraseñas: permite probar muchas contraseñas por segundo. Un sistema real debe emplear Argon2id, bcrypt o PBKDF2 con parámetros de coste adecuados.
* **Cifrado en tránsito (`SSLServerSocket` / `SSLSocket`):** `SslContextFactory` carga `keystore/broker.jks` con `KeyStore`, inicializa `KeyManagerFactory` y crea contextos TLS con protocolos 1.2/1.3. El socket cliente valida la cadena de certificados y el nombre del host; no se usa un `TrustManager` que acepte cualquier certificado.
* **Secretos de TLS:** La ruta y las contraseñas se configuran mediante `TELLO_KEYSTORE_PATH`, `TELLO_KEYSTORE_PASSWORD`, `TELLO_KEY_PASSWORD` y, si se usa un almacén de confianza separado, `TELLO_TRUSTSTORE_PATH` / `TELLO_TRUSTSTORE_PASSWORD`. El keystore privado está excluido de Git.
* **Autorización por Token UUID:** Cada turno genera un identificador único irrepetible con `UUID.randomUUID().toString()`. Cualquier orden recibida por TCP cuyo token no coincida exactamente con el de la sesión activa vigente es descartada inmediatamente antes de tocar el socket UDP `8889`.

---

## 5. Manual de Instalación y Pruebas

### 5.1. Requisitos Previos
* **JDK 17 o superior** instalado y configurado en el `PATH`.
* **Gradle** (incluido mediante el wrapper `./gradlew` en el repositorio).

### 5.2. Preparación del Entorno (Certificado TLS y Usuarios)

1. **Clonar el repositorio:**
   ```bash
   git clone https://github.com/finaMarin/dron-fina-bryan.git
   cd dron-fina-bryan
   ```

2. **Generar el certificado autofirmado para TLS (JDK 17 o posterior):**
   Provisiona `TELLO_KEYSTORE_PASSWORD` y `TELLO_KEY_PASSWORD` en el entorno de la sesión mediante el gestor de secretos local; no escribas sus valores en el comando, el repositorio ni el historial del shell. En PowerShell, crea el directorio y ejecuta:
   ```powershell
   New-Item -ItemType Directory -Force keystore | Out-Null
   keytool -genkeypair `
     -alias tello-broker `
     -keyalg RSA -keysize 3072 -sigalg SHA256withRSA `
     -validity 365 -storetype JKS `
     -keystore keystore\broker.jks `
     -storepass:env TELLO_KEYSTORE_PASSWORD `
     -keypass:env TELLO_KEY_PASSWORD `
     -dname "CN=localhost, OU=DAM, O=Tello Mission Control Hub, C=ES" `
     -ext "SAN=dns:localhost,ip:127.0.0.1"
   ```
   El alias `tello-broker` guarda una clave RSA de 3072 bits en un almacén JKS con validez de un año. El SAN permite conexiones verificadas a `localhost` y `127.0.0.1`; añade los nombres/IP reales del Broker si los clientes usan otros. Para un cliente remoto, importa el certificado público del Broker en su truststore: no desactives la validación TLS. `SslContextFactory` lee el JKS y las variables de entorno al arrancar. El archivo `broker.jks` es local y está excluido de Git.

   Para crear un truststore de cliente sin compartir la clave privada del Broker, exporta e importa únicamente el certificado público:
   ```powershell
   keytool -exportcert -rfc -alias tello-broker `
     -keystore keystore\broker.jks `
     -storepass:env TELLO_KEYSTORE_PASSWORD `
     -file keystore\broker.cer
   keytool -importcert -noprompt -alias tello-broker `
     -file keystore\broker.cer `
     -storetype JKS -keystore keystore\client-truststore.jks `
     -storepass:env TELLO_TRUSTSTORE_PASSWORD
   ```
   Configura `TELLO_TRUSTSTORE_PATH=keystore\client-truststore.jks` y la contraseña de ese almacén en `TELLO_TRUSTSTORE_PASSWORD` para los clientes. `SslContextFactory` usa un contexto cliente separado, sin cargar ni presentar la clave privada del Broker.

3. **Configurar usuarios:**
   El almacén incluye las cuentas de desarrollo `pilot1`, `pilot2` y `pilot3`, todas con la contraseña `tello123`. Cámbialas antes de conectar un dron real. Para añadir otra cuenta, ejecuta `./gradlew createUser -Pusername=<nombre>` desde una consola interactiva. El programa solicita la contraseña sin mostrarla y guarda únicamente su salt y hash en `config/users.db`. Si no hay consola, define `TELLO_NEW_USER_PASSWORD` en el entorno del proceso.

### 5.3. Ejecución del Sistema

1. **Arrancar el Servidor Broker:**
   ```bash
   ./gradlew runBroker
   ```
   *Si no hay un Tello físico conectado a `192.168.10.1`, `HardwareDetector` devuelve el modo simulación y el Broker puede iniciar `TelloSimulator` mediante `SimulatorManager`. El simulador Kotlin escucha UDP `8889` y envía telemetría a UDP `8890`.*

2. **Arrancar Clientes (en terminales separadas):**
   ```bash
   ./gradlew runClient
   ```

3. **Arrancar el simulador manualmente (opcional):**
   ```bash
   ./gradlew runSimulator
   ```
   Usa esta opción de forma independiente; `runBroker` inicia el simulador automáticamente cuando no detecta un Tello físico.

### 5.4. Plan de Pruebas de Verificación

| Prueba | Pasos a ejecutar | Resultado esperado |
| :--- | :--- | :--- |
| **1. Auto-detección y Procesos (RA1)** | Arrancar el Broker sin dron físico y detenerlo con `Ctrl+C`. | Arranca el simulador hijo mostrando su `stdout` y al cerrar ejecuta el *shutdown hook* sin dejar procesos zombi. |
| **2. Cola FIFO y Concurrencia (RA2)** | Conectar `pilot1` y `pilot2` simultáneamente. | `pilot1` recibe `TURN_GRANTED` con su UUID; `pilot2` queda en estado Observador (`QUEUE_POS:1`) recibiendo telemetría. |
| **3. Seguridad y Token UUID (RA5)** | Intentar enviar `COMMAND:takeoff;TOKEN:falso` desde `pilot2` o con token erróneo. | El Broker rechaza la orden con `CMD_ERR:INVALID_TOKEN` y el dron no ejecuta el movimiento. |
| **4. Watchdog y Timeout (RA2)** | Dejar que `pilot1` agote los 60 segundos sin liberar turno (o cerrar su terminal de golpe). | El Broker revoca el token, envía `land` si estaba volando y cede el control automáticamente a `pilot2`. |
| **5. API REST OpenAPI (RA4)** | Ejecutar `curl http://localhost:8080/api/v1/queue`, `/history` y `/telemetry`. | Devuelve respuestas HTTP `200 OK` en formato JSON fieles al contrato `openapi.yaml`. |