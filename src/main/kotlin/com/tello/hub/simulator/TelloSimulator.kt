package com.tello.hub.simulator

import java.io.IOException
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.SocketException
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import java.util.logging.Level
import java.util.logging.Logger

object TelloSimulator {
    private val logger = Logger.getLogger(TelloSimulator::class.java.name)

    @JvmStatic
    fun main(args: Array<String>) {
        val config = SimulatorConfig.from(args)
        val bindAddress = InetAddress.getByName(config.bindHost)
        val initialTelemetryAddress = InetAddress.getByName(config.telemetryHost)

        DatagramSocket(config.controlPort, bindAddress).use { socket ->
            val running = AtomicBoolean(true)
            val state = DroneState()
            val telemetryAddress = AtomicReference(initialTelemetryAddress)
            val telemetryExecutor = Executors.newSingleThreadScheduledExecutor { task ->
                Thread(task, "tello-simulator-telemetry").apply { isDaemon = true }
            }
            val shutdownHook = Thread(
                {
                    running.set(false)
                    socket.close()
                    telemetryExecutor.shutdownNow()
                },
                "tello-simulator-shutdown"
            )
            Runtime.getRuntime().addShutdownHook(shutdownHook)

            logger.info("Tello simulator listening on ${config.bindHost}:${config.controlPort}")
            startShutdownListener(running, socket, telemetryExecutor)
            try {
                telemetryExecutor.scheduleAtFixedRate(
                    {
                        if (running.get()) {
                            val destination = telemetryAddress.get()
                            val telemetry = synchronized(state) { state.telemetry() }
                            try {
                                val bytes = telemetry.toByteArray(StandardCharsets.UTF_8)
                                socket.send(
                                    DatagramPacket(
                                        bytes,
                                        bytes.size,
                                        destination,
                                        config.telemetryPort
                                    )
                                )
                            } catch (exception: IOException) {
                                if (running.get()) {
                                    logger.log(Level.WARNING, "Could not send simulator telemetry", exception)
                                }
                            }
                        }
                    },
                    0L,
                    TELEMETRY_INTERVAL_MILLIS,
                    TimeUnit.MILLISECONDS
                )

                val receiveBuffer = ByteArray(MAX_COMMAND_BYTES)
                while (running.get()) {
                    val packet = DatagramPacket(receiveBuffer, receiveBuffer.size)
                    try {
                        socket.receive(packet)
                    } catch (exception: SocketException) {
                        if (running.get()) {
                            throw exception
                        }
                        break
                    }

                    telemetryAddress.set(packet.address)
                    val command = String(
                        packet.data,
                        packet.offset,
                        packet.length,
                        StandardCharsets.UTF_8
                    )
                    val response = synchronized(state) { state.execute(command) }
                    val responseBytes = response.toByteArray(StandardCharsets.UTF_8)
                    socket.send(
                        DatagramPacket(
                            responseBytes,
                            responseBytes.size,
                            packet.address,
                            packet.port
                        )
                    )
                    logger.fine("Command '${command.trim()}' -> $response")
                }
            } finally {
                running.set(false)
                telemetryExecutor.shutdownNow()
                socket.close()
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook)
                } catch (_: IllegalStateException) {
                    // The JVM is already shutting down and will run the hook.
                }
                logger.info("Tello simulator shut down")
            }
        }
    }

    private fun startShutdownListener(
        running: AtomicBoolean,
        socket: DatagramSocket,
        telemetryExecutor: java.util.concurrent.ScheduledExecutorService
    ) {
        Thread(
            {
                try {
                    System.`in`.bufferedReader(StandardCharsets.UTF_8).use { reader ->
                        while (running.get()) {
                            val line = reader.readLine() ?: break
                            if (line.equals("shutdown", ignoreCase = true)) {
                                running.set(false)
                                socket.close()
                                telemetryExecutor.shutdownNow()
                                logger.info("Received graceful shutdown request")
                                break
                            }
                        }
                    }
                } catch (exception: IOException) {
                    if (running.get()) {
                        logger.log(Level.WARNING, "Could not read simulator shutdown input", exception)
                    }
                }
            },
            "tello-simulator-shutdown-listener"
        ).apply {
            isDaemon = true
            start()
        }
    }

    private data class SimulatorConfig(
        val bindHost: String = "127.0.0.1",
        val controlPort: Int = DEFAULT_CONTROL_PORT,
        val telemetryHost: String = "127.0.0.1",
        val telemetryPort: Int = DEFAULT_TELEMETRY_PORT
    ) {
        companion object {
            fun from(args: Array<String>): SimulatorConfig {
                val values = args.associate { argument ->
                    require(argument.startsWith("--") && argument.contains('=')) {
                        "Expected simulator option in --name=value form: $argument"
                    }
                    val separator = argument.indexOf('=')
                    argument.substring(2, separator) to argument.substring(separator + 1)
                }
                val allowedOptions = setOf("bind-host", "control-port", "telemetry-host", "telemetry-port")
                require(values.keys.all { it in allowedOptions }) {
                    "Unknown simulator option: ${values.keys.first { it !in allowedOptions }}"
                }

                return SimulatorConfig(
                    bindHost = values["bind-host"] ?: "127.0.0.1",
                    controlPort = values["control-port"]?.toPort("control-port") ?: DEFAULT_CONTROL_PORT,
                    telemetryHost = values["telemetry-host"] ?: "127.0.0.1",
                    telemetryPort = values["telemetry-port"]?.toPort("telemetry-port")
                        ?: DEFAULT_TELEMETRY_PORT
                )
            }

            private fun String.toPort(optionName: String): Int {
                val port = toIntOrNull()
                require(port != null && port in 1..65535) {
                    "Option --$optionName must be a valid UDP port"
                }
                return port
            }
        }
    }

    private class DroneState {
        private var flying = false
        private var battery = INITIAL_BATTERY
        private var altitude = 0
        private var yaw = 0
        private var pitch = 0
        private var roll = 0
        private var speedX = 0
        private var speedY = 0
        private var speedZ = 0
        private var lastBatteryUpdateNanos = System.nanoTime()
        private var batteryRemainderNanos = 0L

        fun execute(rawCommand: String): String {
            val parts = rawCommand.trim().lowercase(Locale.ROOT).split(WHITESPACE)
                .filter { it.isNotEmpty() }
            if (parts.isEmpty()) return ERROR_RESPONSE

            updateBattery()
            return when (parts[0]) {
                "command" -> if (parts.size == 1) OK_RESPONSE else ERROR_RESPONSE
                "takeoff" -> takeoff(parts)
                "land" -> land(parts)
                "stop" -> stop(parts)
                "up", "down", "left", "right", "forward", "back" -> move(parts)
                "cw", "ccw" -> rotate(parts)
                else -> ERROR_RESPONSE
            }
        }

        fun telemetry(): String {
            updateBattery()
            val lowTemperature = if (flying) 41 else 40
            val highTemperature = if (flying) 44 else 42
            return "pitch:$pitch;roll:$roll;yaw:$yaw;" +
                "vgx:$speedX;vgy:$speedY;vgz:$speedZ;" +
                "templ:$lowTemperature;temph:$highTemperature;" +
                "tof:$altitude;h:$altitude;bat:$battery"
        }

        private fun takeoff(parts: List<String>): String {
            if (parts.size != 1 || flying || battery == 0) return ERROR_RESPONSE
            flying = true
            altitude = TAKEOFF_ALTITUDE
            clearSpeed()
            return OK_RESPONSE
        }

        private fun land(parts: List<String>): String {
            if (parts.size != 1) return ERROR_RESPONSE
            flying = false
            altitude = 0
            clearSpeed()
            return OK_RESPONSE
        }

        private fun stop(parts: List<String>): String {
            if (parts.size != 1) return ERROR_RESPONSE
            clearSpeed()
            return OK_RESPONSE
        }

        private fun move(parts: List<String>): String {
            if (parts.size != 2 || !flying) return ERROR_RESPONSE
            val distance = parts[1].toIntOrNull()?.takeIf { it in MIN_MOVEMENT..MAX_MOVEMENT }
                ?: return ERROR_RESPONSE

            clearSpeed()
            when (parts[0]) {
                "up" -> {
                    altitude += distance
                    speedZ = MOVEMENT_SPEED
                }
                "down" -> {
                    altitude = (altitude - distance).coerceAtLeast(0)
                    speedZ = -MOVEMENT_SPEED
                }
                "left" -> speedX = -MOVEMENT_SPEED
                "right" -> speedX = MOVEMENT_SPEED
                "forward" -> speedY = MOVEMENT_SPEED
                "back" -> speedY = -MOVEMENT_SPEED
            }
            return OK_RESPONSE
        }

        private fun rotate(parts: List<String>): String {
            if (parts.size != 2 || !flying) return ERROR_RESPONSE
            val degrees = parts[1].toIntOrNull()?.takeIf { it in MIN_ROTATION..MAX_ROTATION }
                ?: return ERROR_RESPONSE

            yaw = if (parts[0] == "cw") {
                (yaw + degrees) % DEGREES_PER_TURN
            } else {
                (yaw - degrees + DEGREES_PER_TURN) % DEGREES_PER_TURN
            }
            clearSpeed()
            return OK_RESPONSE
        }

        private fun clearSpeed() {
            speedX = 0
            speedY = 0
            speedZ = 0
        }

        private fun updateBattery() {
            val now = System.nanoTime()
            val elapsed = now - lastBatteryUpdateNanos
            lastBatteryUpdateNanos = now

            if (!flying || battery == 0) return

            batteryRemainderNanos += elapsed
            while (batteryRemainderNanos >= NANOS_PER_BATTERY_PERCENT && battery > 0) {
                battery--
                batteryRemainderNanos -= NANOS_PER_BATTERY_PERCENT
            }
        }
    }

    private const val DEFAULT_CONTROL_PORT = 8889
    private const val DEFAULT_TELEMETRY_PORT = 8890
    private const val TELEMETRY_INTERVAL_MILLIS = 500L
    private const val MAX_COMMAND_BYTES = 1_024
    private const val INITIAL_BATTERY = 95
    private const val TAKEOFF_ALTITUDE = 80
    private const val MIN_MOVEMENT = 20
    private const val MAX_MOVEMENT = 500
    private const val MIN_ROTATION = 1
    private const val MAX_ROTATION = 360
    private const val DEGREES_PER_TURN = 360
    private const val MOVEMENT_SPEED = 100
    private const val NANOS_PER_BATTERY_PERCENT = 60_000_000_000L
    private val WHITESPACE = Regex("\\s+")
    private const val OK_RESPONSE = "ok"
    private const val ERROR_RESPONSE = "error"
}
