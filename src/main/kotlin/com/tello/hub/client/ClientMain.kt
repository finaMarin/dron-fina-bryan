package com.tello.hub.client

import com.tello.hub.broker.security.SslContextFactory
import com.tello.hub.shared.parseFields
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import java.io.BufferedReader
import java.io.IOException
import java.io.PrintWriter
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicReference
import javax.net.ssl.SSLSocket

fun main(args: Array<String>) = runBlocking {
    val host = args.getOrNull(0) ?: DEFAULT_HOST
    val port = args.getOrNull(1)?.let { value ->
        value.toIntOrNull()?.takeIf { it in 1..65535 } ?: error("Puerto no válido: $value")
    } ?: DEFAULT_PORT

    // Usa el truststore de TELLO_TRUSTSTORE_PATH (o el keystore del broker en local)
    // y comprueba el nombre del host, así que no vale cualquier certificado.
    val socket = try {
        SslContextFactory().createClientSocket(host, port)
    } catch (exception: Exception) {
        println("No se ha podido conectar con $host:$port: ${exception.message}")
        return@runBlocking
    }

    socket.use { TelloClient(it).run() }
}

private class TelloClient(private val socket: SSLSocket) {
    private val reader = socket.inputStream.bufferedReader(StandardCharsets.UTF_8)
    private val writer = PrintWriter(socket.outputStream.writer(StandardCharsets.UTF_8), true)
    private val token = AtomicReference<String?>(null)
    private val telemetry = AtomicReference<Map<String, String>>(emptyMap())

    @Volatile
    private var lowBatteryWarned = false

    suspend fun run() {
        if (!login()) return

        println("Escribe 'ayuda' para ver las órdenes.")
        coroutineScope {
            val receiver = launch(Dispatchers.IO) { receiveMessages(reader) }
            try {
                while (receiver.isActive) {
                    prompt()
                    val input = withContext(Dispatchers.IO) { readlnOrNull() }?.trim() ?: break
                    if (!receiver.isActive) break
                    if (!handleInput(input)) break
                }
            } finally {
                socket.close()
                receiver.cancelAndJoin()
            }
        }
        println("Conexión cerrada.")
    }

    private suspend fun login(): Boolean {
        print("Usuario: ")
        val username = readlnOrNull()?.trim() ?: return false
        val password = readPassword()
        writer.println("AUTH:user=$username;pass=$password")

        val response = withContext(Dispatchers.IO) { reader.readLine() }
        return when {
            response == null -> {
                println("El servidor ha cerrado la conexión.")
                false
            }
            response == "AUTH_OK" -> {
                println("Conectado como $username. Empiezas como observador.")
                true
            }
            response.startsWith("AUTH_ERR:") -> {
                println("No se ha podido iniciar sesión: ${authError(response.substringAfter(':'))}")
                false
            }
            else -> {
                println("Respuesta inesperada del servidor: $response")
                false
            }
        }
    }

    /** Devuelve false cuando el usuario quiere salir. */
    private fun handleInput(input: String): Boolean {
        when (input.lowercase()) {
            "" -> Unit
            "salir", "exit" -> return false
            "ayuda", "help" -> printHelp()
            "estado", "status" -> printStatus()
            "liberar", "release" -> {
                val current = token.get()
                if (current == null) println("No tienes el turno.") else writer.println("RELEASE;TOKEN:$current")
            }
            else -> sendFlightCommand(input.lowercase())
        }
        return true
    }

    private fun sendFlightCommand(command: String) {
        if (!COMMAND_PATTERN.matches(command)) {
            println("Orden no reconocida. Escribe 'ayuda' para ver la lista.")
            return
        }
        val current = token.get()
        if (current == null) {
            println("Eres observador: espera a que te toque el turno.")
            return
        }
        writer.println("COMMAND:$command;TOKEN:$current")
    }

    private fun receiveMessages(reader: BufferedReader) {
        while (true) {
            val line = try {
                reader.readLine()
            } catch (_: IOException) {
                null
            } ?: break

            when {
                line.startsWith("TELEMETRY:") -> onTelemetry(line.substringAfter(':'))
                line.startsWith("QUEUE_POS:") -> {
                    token.set(null)
                    notice("Estás en la cola, posición ${line.substringAfter(':')}.")
                }
                line.startsWith("TURN_GRANTED;") -> onTurnGranted(line)
                line.startsWith("TURN_REVOKED:") -> {
                    token.set(null)
                    notice("Has perdido el turno: ${revokeReason(line.substringAfter(':'))}.")
                }
                line.startsWith("CMD_OK:") -> notice("Dron: ${line.substringAfter(':')}")
                line.startsWith("CMD_ERR:") -> {
                    val reason = line.substringAfter(':')
                    if (reason == "INVALID_TOKEN") token.set(null)
                    notice("La orden ha fallado: ${commandError(reason)}")
                }
                line == "RELEASE_OK" -> {
                    token.set(null)
                    notice("Turno liberado.")
                }
                line.startsWith("RELEASE_ERR:") -> {
                    val reason = line.substringAfter(':')
                    if (reason == "INVALID_TOKEN") token.set(null)
                    notice("No se ha podido liberar el turno: $reason")
                }
                line.startsWith("ERROR:") -> notice("Error del servidor: ${line.substringAfter(':')}")
                else -> notice("Servidor: $line")
            }
        }
        if (!socket.isClosed) {
            notice("Se ha perdido la conexión con el servidor. Pulsa Enter para salir.")
        }
    }

    private fun onTurnGranted(line: String) {
        val fields = parseFields(line.substringAfter(';'))
        val granted = fields["TOKEN"]
        if (granted == null) {
            notice("El servidor ha concedido el turno sin token.")
            return
        }
        token.set(granted)
        notice("¡Te toca! Tienes ${fields["TIMEOUT"] ?: "?"} s para pilotar.")
    }

    private fun onTelemetry(frame: String) {
        val values = parseFields(frame)
        telemetry.set(values)

        val battery = values["bat"]?.toIntOrNull() ?: return
        if (battery < LOW_BATTERY && !lowBatteryWarned) {
            lowBatteryWarned = true
            notice("Batería baja: $battery %")
        } else if (battery >= LOW_BATTERY) {
            lowBatteryWarned = false
        }
    }

    private fun printStatus() {
        val values = telemetry.get()
        val role = if (token.get() != null) "piloto" else "observador"
        if (values.isEmpty()) {
            println("Rol: $role. Todavía no ha llegado telemetría.")
            return
        }
        fun v(key: String) = values[key] ?: "?"
        println("Rol: $role")
        println("Batería: ${v("bat")} %   Altura: ${v("h")} cm")
        println("Temperatura: ${v("templ")}-${v("temph")} °C")
        println("Velocidad x/y/z: ${v("vgx")}/${v("vgy")}/${v("vgz")} cm/s")
    }

    private fun printHelp() {
        println(
            """
            Órdenes de vuelo (solo con el turno):
              takeoff, land, stop
              up/down/left/right/forward/back <20-500>   (cm)
              cw/ccw <1-360>                             (grados)
            Otras:
              estado    telemetría actual
              liberar   deja el turno al siguiente
              salir
            """.trimIndent()
        )
    }

    // Los mensajes del servidor llegan mientras el usuario escribe
    private fun notice(message: String) {
        println("\r$message")
        prompt()
    }

    private fun prompt() {
        print("> ")
        System.out.flush()
    }

    private fun readPassword(): String {
        val console = System.console()
        if (console != null) return String(console.readPassword("Contraseña: "))
        print("Contraseña: ")
        return readlnOrNull() ?: ""
    }

    private fun authError(reason: String) = when (reason) {
        "INVALID_CREDENTIALS" -> "usuario o contraseña incorrectos"
        "SESSION_ALREADY_ACTIVE" -> "ese usuario ya está conectado"
        "MALFORMED_REQUEST" -> "nombre de usuario no válido"
        else -> reason
    }

    private fun revokeReason(reason: String) = when (reason) {
        "TIMEOUT" -> "se ha acabado el tiempo"
        "RELEASED" -> "lo has liberado"
        "DISCONNECTED" -> "desconexión"
        else -> reason
    }

    private fun commandError(reason: String) = when (reason) {
        "INVALID_TOKEN" -> "ya no tienes el turno"
        "MALFORMED_REQUEST" -> "orden mal escrita"
        "UDP_TIMEOUT" -> "el dron no ha respondido"
        "LOW_BATTERY" -> "batería por debajo del 15 %, no se puede despegar"
        "error" -> "el dron la ha rechazado"
        else -> reason
    }
}

private const val DEFAULT_HOST = "localhost"
private const val DEFAULT_PORT = 9000
private const val LOW_BATTERY = 20
private val COMMAND_PATTERN = Regex("(takeoff|land|stop|(up|down|left|right|forward|back) \\d{2,3}|(cw|ccw) \\d{1,3})")
