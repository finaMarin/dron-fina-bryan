package com.tello.hub.broker.core

import com.tello.hub.shared.CommandResult
import com.tello.hub.shared.DroneGateway
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.Collections
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class TurnManagerSessionTest {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val drone = FakeDrone()

    @AfterTest
    fun tearDown() = scope.cancel()

    @Test
    fun `el primero pilota y el segundo espera`() = runBlocking {
        val turns = TurnManager(drone, scope)
        val pilot1 = turns.connect("pilot1")
        val pilot2 = turns.connect("pilot2")

        assertTrue(pilot1.next().startsWith("GRANTED"))
        assertEquals("POS:1", pilot2.next())

        val status = turns.getQueueStatus()
        assertEquals("pilot1", status.activePilot?.username)
        assertEquals(listOf("pilot2"), status.waitingQueue)
    }

    @Test
    fun `una orden con token falso no llega al dron`() = runBlocking {
        val turns = TurnManager(drone, scope)
        val pilot1 = turns.connect("pilot1")
        val token = pilot1.next().substringAfter(':')

        assertFalse(turns.executeCommand("pilot1", "00000000-0000-0000-0000-000000000000", "takeoff").success)
        assertTrue(drone.received.isEmpty())

        assertTrue(turns.executeCommand("pilot1", token, "takeoff").success)
        assertEquals(listOf("takeoff"), drone.received)
        assertEquals("takeoff", turns.getHistory().single().command)
    }

    @Test
    fun `al liberar el turno pasa al siguiente y el primero vuelve a la cola`() = runBlocking {
        val turns = TurnManager(drone, scope)
        val pilot1 = turns.connect("pilot1")
        val pilot2 = turns.connect("pilot2")
        val token = pilot1.next().substringAfter(':')
        pilot2.next()

        assertTrue(turns.releaseTurn("pilot1", token))

        assertEquals("REVOKED:RELEASED", pilot1.next())
        assertEquals("POS:1", pilot1.next())
        assertTrue(pilot2.next().startsWith("GRANTED"))
        assertFalse("land" in drone.received)
    }

    @Test
    fun `si se acaba el tiempo aterriza y cede el turno`() = runBlocking {
        val turns = TurnManager(drone, scope, turnSeconds = 1)
        val pilot1 = turns.connect("pilot1")
        val pilot2 = turns.connect("pilot2")
        pilot1.next()
        pilot2.next()

        assertEquals("REVOKED:TIMEOUT", pilot1.next())
        assertTrue(pilot2.next().startsWith("GRANTED"))
        assertEquals(listOf("land"), drone.received)
    }

    @Test
    fun `si el piloto se desconecta aterriza y el dron queda libre`() = runBlocking {
        val turns = TurnManager(drone, scope)
        val pilot1 = turns.connect("pilot1")
        pilot1.next()

        turns.onClientDisconnected("pilot1")

        assertEquals(listOf("land"), drone.received)
        assertNull(turns.getQueueStatus().activePilot)
    }

    @Test
    fun `los avisos llegan en orden`() = runBlocking {
        val turns = TurnManager(drone, scope)
        val pilot1 = turns.connect("pilot1")
        val pilot2 = turns.connect("pilot2", slow = true)
        val token = pilot1.next().substringAfter(':')

        // pilot2 sigue atascado en su primer aviso cuando le llega el turno;
        // aun así el GRANTED tiene que llegarle después del POS:1
        turns.releaseTurn("pilot1", token)
        pilot2.gate.complete(Unit)

        assertEquals("POS:1", pilot2.next())
        assertTrue(pilot2.next().startsWith("GRANTED"))
    }

    private suspend fun TurnManager.connect(username: String, slow: Boolean = false): FakeClient {
        val client = FakeClient()
        if (!slow) client.gate.complete(Unit)
        enqueueClient(
            username,
            onTurnGranted = { token, _ -> client.events.send("GRANTED:$token") },
            onQueuePositionChanged = { position ->
                client.gate.await()
                client.events.send("POS:$position")
            },
            onTurnRevoked = { reason -> client.events.send("REVOKED:$reason") }
        )
        return client
    }

    private class FakeClient {
        val events = Channel<String>(Channel.UNLIMITED)
        val gate = CompletableDeferred<Unit>()

        suspend fun next(): String = withTimeout(5_000) { events.receive() }
    }

    private class FakeDrone : DroneGateway {
        val received: MutableList<String> = Collections.synchronizedList(mutableListOf())

        override suspend fun sendCommand(command: String): CommandResult {
            received.add(command)
            return CommandResult(true, "ok")
        }

        override fun startTelemetryListener(scope: CoroutineScope) = Unit
        override fun stop() = Unit
    }
}
