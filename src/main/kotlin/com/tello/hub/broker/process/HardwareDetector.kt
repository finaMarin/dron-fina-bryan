package com.tello.hub.broker.process

import java.io.IOException
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.SocketTimeoutException
import java.nio.charset.StandardCharsets
import java.util.logging.Level
import java.util.logging.Logger

enum class HardwareMode {
    REAL,
    SIMULATION
}

data class HardwareDetectionResult(
    val mode: HardwareMode,
    val detail: String
) {
    val isReal: Boolean
        get() = mode == HardwareMode.REAL
}

class HardwareDetector(
    private val timeoutMillis: Int = DEFAULT_TIMEOUT_MILLIS,
    private val targetPort: Int = TELLO_CONTROL_PORT,
    private val logger: Logger = Logger.getLogger(HardwareDetector::class.java.name)
) {
    init {
        require(timeoutMillis > 0) { "timeoutMillis must be positive" }
        require(targetPort in 1..65535) { "targetPort must be a valid UDP port" }
    }

    fun detect(): HardwareDetectionResult {
        val target = InetAddress.getByName(TELLO_IP)
        val command = "command".toByteArray(StandardCharsets.UTF_8)
        val request = DatagramPacket(command, command.size, target, targetPort)
        val deadline = System.nanoTime() + timeoutMillis * NANOS_PER_MILLI

        try {
            DatagramSocket().use { socket ->
                val responseBytes = ByteArray(MAX_RESPONSE_BYTES)
                val responsePacket = DatagramPacket(responseBytes, responseBytes.size)
                socket.send(request)

                while (true) {
                    val remainingNanos = deadline - System.nanoTime()
                    if (remainingNanos <= 0) {
                        return simulationResult("No response from $TELLO_IP:$targetPort")
                    }

                    socket.soTimeout =
                        ((remainingNanos + NANOS_PER_MILLI - 1) / NANOS_PER_MILLI)
                            .coerceAtLeast(1)
                            .toInt()

                    try {
                        responsePacket.length = responseBytes.size
                        socket.receive(responsePacket)
                    } catch (_: SocketTimeoutException) {
                        return simulationResult("No response from $TELLO_IP:$targetPort")
                    }

                    val response = String(
                        responsePacket.data,
                        responsePacket.offset,
                        responsePacket.length,
                        StandardCharsets.UTF_8
                    ).trim()
                    if (responsePacket.address == target && response.equals("ok", ignoreCase = true)) {
                        val detail = "Tello detected at $TELLO_IP:$targetPort; using real mode"
                        logger.info(detail)
                        return HardwareDetectionResult(HardwareMode.REAL, detail)
                    }
                }
            }
        } catch (exception: IOException) {
            logger.log(
                Level.WARNING,
                "Could not detect a Tello at $TELLO_IP:$targetPort; using simulation mode",
                exception
            )
            return HardwareDetectionResult(
                HardwareMode.SIMULATION,
                "Network detection failed: ${exception.message ?: exception.javaClass.simpleName}"
            )
        }
    }

    private fun simulationResult(detail: String): HardwareDetectionResult {
        val message = "$detail; using simulation mode"
        logger.info(message)
        return HardwareDetectionResult(HardwareMode.SIMULATION, message)
    }

    companion object {
        const val TELLO_IP = "192.168.10.1"
        const val TELLO_CONTROL_PORT = 8889
        const val DEFAULT_TIMEOUT_MILLIS = 1_500
        private const val MAX_RESPONSE_BYTES = 512
        private const val NANOS_PER_MILLI = 1_000_000L
    }
}
