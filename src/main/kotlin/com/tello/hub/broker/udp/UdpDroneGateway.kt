package com.tello.hub.broker.udp

import com.tello.hub.shared.CommandResult
import com.tello.hub.shared.DroneGateway
import com.tello.hub.shared.TelemetryData
import com.tello.hub.shared.TelemetryProvider
import com.tello.hub.shared.parseFields
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.io.IOException
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.charset.StandardCharsets
import java.util.logging.Logger

class UdpDroneGateway(
    droneHost: String = "127.0.0.1",
    private val commandPort: Int = 8889,
    private val telemetryPort: Int = 8890,
    private val telemetryProvider: TelemetryProvider
) : DroneGateway {
    private val logger = Logger.getLogger(UdpDroneGateway::class.java.name)
    private val droneAddress = InetAddress.getByName(droneHost)

    // El SDK pide enviar y recibir por el mismo puerto, y el Tello solo
    // atiende una orden a la vez: un socket y un Mutex para serializarlas.
    private val commandSocket = DatagramSocket()
    private val commandMutex = Mutex()

    @Volatile
    private var lastCommandAt = 0L

    private var telemetrySocket: DatagramSocket? = null
    private var telemetryJob: Job? = null
    private var keepAliveJob: Job? = null

    override suspend fun sendCommand(command: String): CommandResult {
        if (command == "takeoff" && batteryTooLow()) {
            return CommandResult(false, "LOW_BATTERY")
        }

        return commandMutex.withLock {
            withContext(Dispatchers.IO) {
                discardLateResponses()
                lastCommandAt = System.currentTimeMillis()

                val payload = command.toByteArray(StandardCharsets.US_ASCII)
                commandSocket.soTimeout = timeoutFor(command)
                commandSocket.send(DatagramPacket(payload, payload.size, droneAddress, commandPort))

                val buffer = ByteArray(RESPONSE_BUFFER_SIZE)
                val packet = DatagramPacket(buffer, buffer.size)
                try {
                    commandSocket.receive(packet)
                } catch (_: SocketTimeoutException) {
                    return@withContext CommandResult(false, "UDP_TIMEOUT")
                }
                val response = String(packet.data, 0, packet.length, StandardCharsets.US_ASCII).trim()
                CommandResult(response.equals("ok", ignoreCase = true), response)
            }
        }
    }

    @Synchronized
    override fun startTelemetryListener(scope: CoroutineScope) {
        if (telemetryJob?.isActive == true) return

        val socket = DatagramSocket(telemetryPort)
        telemetrySocket = socket
        telemetryJob = scope.launch(Dispatchers.IO) {
            val buffer = ByteArray(TELEMETRY_BUFFER_SIZE)
            try {
                while (isActive) {
                    val packet = DatagramPacket(buffer, buffer.size)
                    socket.receive(packet)
                    val frame = String(packet.data, 0, packet.length, StandardCharsets.US_ASCII).trim()
                    telemetryProvider.publish(frame.toTelemetryData())
                }
            } catch (exception: SocketException) {
                if (isActive) throw exception
            } finally {
                socket.close()
            }
        }
    }

    /**
     * El Tello aterriza solo si pasa 15 s sin recibir ninguna orden. Si el
     * piloto lleva 10 s sin enviar nada se le pregunta la batería, que cuenta
     * como orden y de paso queda en el log.
     */
    @Synchronized
    fun startKeepAlive(scope: CoroutineScope) {
        if (keepAliveJob?.isActive == true) return

        keepAliveJob = scope.launch {
            while (isActive) {
                delay(KEEP_ALIVE_MILLIS)
                if (System.currentTimeMillis() - lastCommandAt < KEEP_ALIVE_MILLIS) continue
                try {
                    val result = sendCommand("battery?")
                    logger.fine("Keepalive battery?: ${result.message}")
                } catch (_: IOException) {
                    // Si el dron no está a tiro ya lo veremos en la próxima orden
                }
            }
        }
    }

    @Synchronized
    override fun stop() {
        keepAliveJob?.cancel()
        keepAliveJob = null
        telemetryJob?.cancel()
        telemetryJob = null
        telemetrySocket?.close()
        telemetrySocket = null
        commandSocket.close()
    }

    private fun batteryTooLow(): Boolean {
        val telemetry = telemetryProvider.getLatestTelemetry()
        // Sin ninguna trama todavía no sabemos la batería, así que no se bloquea
        return telemetry.rawFrame.isNotEmpty() && telemetry.battery < MIN_TAKEOFF_BATTERY
    }

    /** Respuestas de órdenes anteriores que llegaron después de su timeout. */
    private fun discardLateResponses() {
        commandSocket.soTimeout = 1
        val buffer = ByteArray(RESPONSE_BUFFER_SIZE)
        try {
            while (true) {
                commandSocket.receive(DatagramPacket(buffer, buffer.size))
            }
        } catch (_: SocketTimeoutException) {
            // no queda nada pendiente
        }
    }

    private fun String.toTelemetryData(): TelemetryData {
        val values = parseFields(this)
        fun value(key: String): Int = values[key]?.toIntOrNull() ?: 0

        return TelemetryData(
            battery = value("bat"),
            altitude = value("h"),
            tempLow = value("templ"),
            tempHigh = value("temph"),
            speedX = value("vgx"),
            speedY = value("vgy"),
            speedZ = value("vgz"),
            rawFrame = this
        )
    }

    private fun timeoutFor(command: String): Int = when (command.substringBefore(' ')) {
        "takeoff", "land" -> TAKEOFF_LAND_TIMEOUT_MILLIS
        else -> RESPONSE_TIMEOUT_MILLIS
    }

    private companion object {
        const val RESPONSE_TIMEOUT_MILLIS = 7_000
        const val TAKEOFF_LAND_TIMEOUT_MILLIS = 20_000
        const val KEEP_ALIVE_MILLIS = 10_000L
        const val MIN_TAKEOFF_BATTERY = 15
        const val RESPONSE_BUFFER_SIZE = 1024
        const val TELEMETRY_BUFFER_SIZE = 4096
    }
}
