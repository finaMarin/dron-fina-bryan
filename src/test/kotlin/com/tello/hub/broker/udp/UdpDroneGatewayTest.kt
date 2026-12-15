package com.tello.hub.broker.udp

import com.tello.hub.broker.core.TelemetryBus
import com.tello.hub.shared.TelemetryData
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.SocketException
import java.nio.charset.StandardCharsets
import java.util.Collections
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class UdpDroneGatewayTest {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val fakeTello = DatagramSocket(0, InetAddress.getLoopbackAddress())
    private val received: MutableList<String> = Collections.synchronizedList(mutableListOf())
    private val telemetry = TelemetryBus()

    @AfterTest
    fun tearDown() {
        fakeTello.close()
        scope.cancel()
    }

    @Test
    fun `envia las ordenes en orden y lee la respuesta del dron`() = runBlocking {
        startFakeTello()
        val gateway = gateway()

        val results = listOf("command", "takeoff", "forward 100", "cw 90", "land").map { gateway.sendCommand(it) }

        assertTrue(results.all { it.success })
        assertEquals(listOf("command", "takeoff", "forward 100", "cw 90", "land"), received.toList())
        gateway.stop()
    }

    @Test
    fun `sin respuesta devuelve UDP_TIMEOUT`() = runBlocking {
        startFakeTello(silentOn = "forward 100")
        val gateway = gateway()

        val result = gateway.sendCommand("forward 100")

        assertFalse(result.success)
        assertEquals("UDP_TIMEOUT", result.message)
        gateway.stop()
    }

    @Test
    fun `no despega con la bateria por debajo del 15 por ciento`() = runBlocking {
        startFakeTello()
        telemetry.publish(TelemetryData(10, 0, 40, 42, 0, 0, 0, "bat:10"))
        val gateway = gateway()

        val result = gateway.sendCommand("takeoff")

        assertEquals("LOW_BATTERY", result.message)
        assertTrue(received.isEmpty())
        gateway.stop()
    }

    @Test
    fun `publica la telemetria que llega al puerto 8890`() = runBlocking {
        // Puerto libre cualquiera para no chocar con un broker que esté en marcha
        val telemetryPort = DatagramSocket(0).use { it.localPort }
        val gateway = UdpDroneGateway("127.0.0.1", fakeTello.localPort, telemetryPort, telemetry)
        gateway.startTelemetryListener(scope)

        val frame = "pitch:0;roll:0;yaw:0;vgx:0;vgy:10;vgz:0;templ:41;temph:44;tof:80;h:80;bat:87;\r\n"
            .toByteArray(StandardCharsets.US_ASCII)
        val sender = DatagramSocket()
        // Se reenvía hasta que llega, por si el listener aún no estaba escuchando
        val sending = scope.launch {
            while (true) {
                sender.send(DatagramPacket(frame, frame.size, InetAddress.getLoopbackAddress(), telemetryPort))
                delay(100)
            }
        }
        val data = withTimeout(5_000) { telemetry.telemetryFlow.first { it.battery == 87 } }
        sending.cancel()
        sender.close()

        assertEquals(80, data.altitude)
        assertEquals(10, data.speedY)
        gateway.stop()
    }

    private fun gateway() = UdpDroneGateway(
        droneHost = "127.0.0.1",
        commandPort = fakeTello.localPort,
        telemetryPort = 0,
        telemetryProvider = telemetry
    )

    /** Contesta "ok" a todo, como el Tello, salvo a la orden indicada. */
    private fun startFakeTello(silentOn: String? = null) {
        scope.launch {
            val buffer = ByteArray(1024)
            while (true) {
                val packet = DatagramPacket(buffer, buffer.size)
                try {
                    fakeTello.receive(packet)
                } catch (_: SocketException) {
                    break
                }
                val command = String(packet.data, 0, packet.length, StandardCharsets.US_ASCII)
                received.add(command)
                if (command == silentOn) continue
                val reply = "ok".toByteArray(StandardCharsets.US_ASCII)
                fakeTello.send(DatagramPacket(reply, reply.size, packet.socketAddress))
            }
        }
    }
}
