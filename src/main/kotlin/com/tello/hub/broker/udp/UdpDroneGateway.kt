package com.tello.hub.broker.udp

import com.tello.hub.shared.CommandResult
import com.tello.hub.shared.DroneGateway
import com.tello.hub.shared.TelemetryData
import com.tello.hub.shared.TelemetryProvider
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.charset.StandardCharsets

class UdpDroneGateway(
    private val droneHost: String = "127.0.0.1",
    private val commandPort: Int = 8889,
    private val telemetryPort: Int = 8890,
    private val telemetryProvider: TelemetryProvider
) : DroneGateway {
    private val lifecycleLock = Any()

    @Volatile
    private var telemetrySocket: DatagramSocket? = null

    private var telemetryJob: Job? = null

    override suspend fun sendCommand(command: String): CommandResult = withContext(Dispatchers.IO) {
        try {
            DatagramSocket().use { socket ->
                socket.soTimeout = COMMAND_TIMEOUT_MILLIS
                val destination = InetAddress.getByName(droneHost)
                val commandBytes = command.toByteArray(StandardCharsets.US_ASCII)
                socket.send(
                    DatagramPacket(
                        commandBytes,
                        commandBytes.size,
                        destination,
                        commandPort
                    )
                )

                val responseBuffer = ByteArray(RESPONSE_BUFFER_SIZE)
                val responsePacket = DatagramPacket(responseBuffer, responseBuffer.size)
                socket.receive(responsePacket)
                val response = String(
                    responsePacket.data,
                    responsePacket.offset,
                    responsePacket.length,
                    StandardCharsets.US_ASCII
                ).trim()
                CommandResult(response.equals("ok", ignoreCase = true), response)
            }
        } catch (_: SocketTimeoutException) {
            CommandResult(false, "UDP_TIMEOUT")
        }
    }

    override fun startTelemetryListener(scope: CoroutineScope) {
        synchronized(lifecycleLock) {
            if (telemetryJob?.isActive == true) {
                return
            }

            telemetryJob = scope.launch(Dispatchers.IO) {
                val listenerJob = currentCoroutineContext()[Job]
                var socket: DatagramSocket? = null
                try {
                    synchronized(lifecycleLock) {
                        if (isActive) {
                            socket = DatagramSocket(telemetryPort)
                            telemetrySocket = socket
                        }
                    }

                    val listenerSocket = socket ?: return@launch
                    val buffer = ByteArray(TELEMETRY_BUFFER_SIZE)
                    while (isActive) {
                        val packet = DatagramPacket(buffer, buffer.size)
                        listenerSocket.receive(packet)
                        val rawFrame = String(
                            packet.data,
                            packet.offset,
                            packet.length,
                            StandardCharsets.US_ASCII
                        )
                        telemetryProvider.publish(rawFrame.toTelemetryData())
                    }
                } catch (exception: SocketException) {
                    if (isActive) {
                        throw exception
                    }
                } finally {
                    socket?.close()
                    synchronized(lifecycleLock) {
                        if (telemetrySocket === socket) {
                            telemetrySocket = null
                        }
                        if (telemetryJob === listenerJob) {
                            telemetryJob = null
                        }
                    }
                }
            }
        }
    }

    override fun stop() {
        synchronized(lifecycleLock) {
            telemetryJob?.cancel()
            telemetryJob = null
            telemetrySocket?.close()
            telemetrySocket = null
        }
    }

    private fun String.toTelemetryData(): TelemetryData {
        val values = split(';')
            .mapNotNull { field ->
                val separator = field.indexOf(':')
                if (separator <= 0) {
                    null
                } else {
                    field.substring(0, separator) to field.substring(separator + 1)
                }
            }
            .toMap()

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

    private companion object {
        const val COMMAND_TIMEOUT_MILLIS = 3000
        const val RESPONSE_BUFFER_SIZE = 1024
        const val TELEMETRY_BUFFER_SIZE = 4096
    }
}
