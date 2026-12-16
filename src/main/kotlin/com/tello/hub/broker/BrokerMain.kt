package com.tello.hub.broker

import com.tello.hub.broker.api.RestApiServer
import com.tello.hub.broker.core.TelemetryBus
import com.tello.hub.broker.core.TurnManager
import com.tello.hub.broker.process.HardwareDetector
import com.tello.hub.broker.process.HardwareMode
import com.tello.hub.broker.process.SimulatorManager
import com.tello.hub.broker.security.PasswordHasher
import com.tello.hub.broker.security.SslContextFactory
import com.tello.hub.broker.tcp.TcpBrokerServer
import com.tello.hub.broker.udp.UdpDroneGateway
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import java.util.logging.Logger

fun main() = runBlocking {
    val logger = Logger.getLogger("com.tello.hub.broker")
    val shutdownSignal = CompletableDeferred<Unit>()
    val shutdownHook = Thread(
        { shutdownSignal.complete(Unit) },
        "tello-broker-shutdown"
    )
    val brokerScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    val simulator = SimulatorManager()
    var gateway: UdpDroneGateway? = null
    var restServer: RestApiServer? = null
    var tcpServer: TcpBrokerServer? = null

    Runtime.getRuntime().addShutdownHook(shutdownHook)
    try {
        val detection = HardwareDetector().detect()
        val isSimulation = detection.mode == HardwareMode.SIMULATION
        logger.info(detection.detail)
        if (isSimulation) simulator.start()

        val telemetry = TelemetryBus()
        val droneHost = System.getenv("TELLO_DRONE_HOST")
            ?: if (isSimulation) "127.0.0.1" else HardwareDetector.TELLO_IP
        val droneGateway = UdpDroneGateway(droneHost = droneHost, telemetryProvider = telemetry)
        gateway = droneGateway
        droneGateway.startTelemetryListener(brokerScope)
        droneGateway.startKeepAlive(brokerScope)

        val turnManager = TurnManager(droneGateway, brokerScope)
        val restPort = configuredPort("TELLO_REST_PORT", 8080)
        val tcpPort = configuredPort("TELLO_TCP_PORT", TcpBrokerServer.DEFAULT_PORT)
        restServer = RestApiServer(turnManager, telemetry, restPort)
        tcpServer = TcpBrokerServer(
            sslContextFactory = SslContextFactory(),
            turnController = turnManager,
            telemetryProvider = telemetry,
            passwordHasher = PasswordHasher(),
            port = tcpPort
        )

        restServer.start()
        tcpServer.start()
        logger.info("Broker ready: TLS TCP $tcpPort, REST $restPort")
        shutdownSignal.await()
    } finally {
        try {
            tcpServer?.stop()
        } finally {
            try {
                restServer?.stop()
            } finally {
                try {
                    gateway?.stop()
                } finally {
                    brokerScope.cancel()
                    try {
                        simulator.close()
                    } finally {
                        try {
                            Runtime.getRuntime().removeShutdownHook(shutdownHook)
                        } catch (_: IllegalStateException) {
                            // The JVM is already running shutdown hooks.
                        }
                    }
                }
            }
        }
    }
}

private fun configuredPort(name: String, default: Int): Int {
    val value = System.getenv(name) ?: return default
    val port = value.toIntOrNull()
    require(port != null && port in 1..65535) { "$name must be a valid TCP port" }
    return port
}
