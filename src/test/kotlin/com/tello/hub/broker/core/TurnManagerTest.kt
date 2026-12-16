package com.tello.hub.broker.core

import com.tello.hub.shared.CommandResult
import com.tello.hub.shared.DroneGateway
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import java.util.Collections

class TurnManagerTest {
    @Test
    fun `turns are granted in FIFO order and tokens authorize commands`() = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        try {
            val manager = TurnManager(FakeDroneGateway(), scope, turnSeconds = 30)
            var firstToken: String? = null
            var secondToken: String? = null
            val secondPositions = mutableListOf<Int>()

            manager.enqueueClient(
                "pilot1",
                onTurnGranted = { token, _ -> firstToken = token },
                onQueuePositionChanged = {},
                onTurnRevoked = {}
            )
            manager.enqueueClient(
                "pilot2",
                onTurnGranted = { token, _ -> secondToken = token },
                onQueuePositionChanged = { secondPositions += it },
                onTurnRevoked = {}
            )

            assertNotNull(firstToken)
            assertEquals(listOf(1), secondPositions)
            assertFalse(manager.executeCommand("pilot2", firstToken, "takeoff").success)

            assertTrue(manager.releaseTurn("pilot1", firstToken))
            assertNotNull(secondToken)
            assertFalse(manager.executeCommand("pilot1", firstToken, "land").success)
            assertTrue(manager.executeCommand("pilot2", secondToken, "up 50").success)
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `slow drone command does not block queue state reads`() = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        val commandStarted = CompletableDeferred<Unit>()
        val finishCommand = CompletableDeferred<Unit>()
        try {
            val gateway = FakeDroneGateway {
                commandStarted.complete(Unit)
                finishCommand.await()
                CommandResult(true, "ok")
            }
            val manager = TurnManager(gateway, scope, turnSeconds = 30)
            var token: String? = null
            manager.enqueueClient(
                "pilot1",
                onTurnGranted = { value, _ -> token = value },
                onQueuePositionChanged = {},
                onTurnRevoked = {}
            )

            val command = async { manager.executeCommand("pilot1", assertNotNull(token), "forward 50") }
            commandStarted.await()
            assertEquals("pilot1", withTimeout(1_000) { manager.getQueueStatus() }.activePilot?.username)
            finishCommand.complete(Unit)
            assertTrue(command.await().success)
        } finally {
            finishCommand.complete(Unit)
            scope.cancel()
        }
    }

    @Test
    fun `expired turn sends land and advances the queue`() = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        try {
            val gateway = FakeDroneGateway()
            val manager = TurnManager(gateway, scope, turnSeconds = 1)
            val secondTurn = CompletableDeferred<String>()

            manager.enqueueClient("pilot1", { _, _ -> }, {}, {})
            manager.enqueueClient(
                "pilot2",
                onTurnGranted = { token, _ -> secondTurn.complete(token) },
                onQueuePositionChanged = {},
                onTurnRevoked = {}
            )

            assertNotNull(withTimeout(2_500) { secondTurn.await() })
            assertTrue("land" in gateway.commands)
        } finally {
            scope.cancel()
        }
    }
}

private class FakeDroneGateway(
    private val command: suspend (String) -> CommandResult = { CommandResult(true, "ok") }
) : DroneGateway {
    val commands = Collections.synchronizedList(mutableListOf<String>())

    override suspend fun sendCommand(command: String): CommandResult {
        commands += command
        return this.command(command)
    }

    override fun startTelemetryListener(scope: CoroutineScope) = Unit

    override fun stop() = Unit
}
