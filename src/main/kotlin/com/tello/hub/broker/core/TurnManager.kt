package com.tello.hub.broker.core

import com.tello.hub.shared.ActivePilotInfo
import com.tello.hub.shared.CommandResult
import com.tello.hub.shared.DroneGateway
import com.tello.hub.shared.HistoryEntry
import com.tello.hub.shared.QueueStatus
import com.tello.hub.shared.TurnController
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Instant
import java.util.ArrayDeque
import java.util.UUID
import java.util.logging.Level
import java.util.logging.Logger

class TurnManager(
    private val droneGateway: DroneGateway,
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
    private val turnSeconds: Int = TURN_SECONDS
) : TurnController {
    private val logger = Logger.getLogger(TurnManager::class.java.name)
    private val mutex = Mutex()
    private val commandMutex = Mutex()
    private val waitingQueue = ArrayDeque<Pilot>()
    private val history = mutableListOf<HistoryEntry>()
    private val watchdog = Watchdog(scope, turnSeconds)

    private var activeTurn: ActiveTurn? = null
    private var nextHistoryId = 1

    override suspend fun enqueueClient(
        username: String,
        onTurnGranted: suspend (token: String, timeoutSec: Int) -> Unit,
        onQueuePositionChanged: suspend (position: Int) -> Unit,
        onTurnRevoked: suspend (reason: String) -> Unit
    ) {
        val pilot = Pilot(username, onTurnGranted, onQueuePositionChanged, onTurnRevoked)
        mutex.withLock {
            if (activeTurn == null) {
                grantLocked(pilot)
            } else {
                waitingQueue.addLast(pilot)
                val position = waitingQueue.size
                pilot.notify { onQueuePositionChanged(position) }
            }
        }
    }

    override suspend fun executeCommand(
        username: String,
        token: String,
        command: String
    ): CommandResult = commandMutex.withLock {
        val turnIsActive = mutex.withLock {
            activeTurn?.let { it.pilot.username == username && it.token == token } == true
        }
        if (!turnIsActive) {
            return@withLock CommandResult(false, "No active turn for this username and token")
        }

        val result = droneGateway.sendCommand(command)
        mutex.withLock {
            history.add(HistoryEntry(nextHistoryId++, Instant.now().toString(), username, command))
        }
        result
    }

    override suspend fun releaseTurn(username: String, token: String): Boolean =
        commandMutex.withLock {
            mutex.withLock {
                val turn = activeTurn
                if (turn == null || turn.pilot.username != username || turn.token != token) {
                    return@withLock false
                }
                endTurnLocked("RELEASED", requeue = true)
                true
            }
        }

    override suspend fun onClientDisconnected(username: String) = commandMutex.withLock {
        val activeClientDisconnected = mutex.withLock {
            waitingQueue.filter { it.username == username }.forEach { pilot ->
                pilot.close()
                waitingQueue.remove(pilot)
            }
            activeTurn?.pilot?.username == username
        }
        if (activeClientDisconnected) {
            landSafely("DISCONNECTED")
            mutex.withLock {
                if (activeTurn?.pilot?.username == username) {
                    endTurnLocked("DISCONNECTED", requeue = false)
                }
            }
        } else {
            mutex.withLock { notifyPositionsLocked() }
        }
    }

    override suspend fun getQueueStatus(): QueueStatus = mutex.withLock {
        QueueStatus(
            activePilot = activeTurn?.let { ActivePilotInfo(it.pilot.username, watchdog.remainingSeconds()) },
            waitingQueue = waitingQueue.map { it.username }
        )
    }

    override suspend fun getHistory(): List<HistoryEntry> = mutex.withLock { history.toList() }

    private suspend fun onTurnExpired(token: String) = commandMutex.withLock {
        val turnExpired = mutex.withLock { activeTurn?.token == token }
        if (!turnExpired) return@withLock

        landSafely("TIMEOUT")
        mutex.withLock {
            if (activeTurn?.token == token) {
                endTurnLocked("TIMEOUT", requeue = true)
            }
        }
    }

    private fun grantLocked(pilot: Pilot) {
        val token = UUID.randomUUID().toString()
        activeTurn = ActiveTurn(pilot, token)
        watchdog.start { onTurnExpired(token) }
        pilot.notify { onTurnGranted(token, turnSeconds) }
    }

    /**
     * Cierra el turno actual y se lo pasa al primero de la cola. Si el piloto
     * sigue conectado vuelve al final de la cola para poder pilotar otra vez.
     */
    private fun endTurnLocked(reason: String, requeue: Boolean) {
        val turn = activeTurn ?: return
        activeTurn = null
        watchdog.stop()

        turn.pilot.notify { onTurnRevoked(reason) }
        if (requeue) {
            waitingQueue.addLast(turn.pilot)
        } else {
            turn.pilot.close()
        }

        waitingQueue.pollFirst()?.let { grantLocked(it) }
        notifyPositionsLocked()
    }

    private suspend fun landSafely(reason: String) {
        try {
            val result = droneGateway.sendCommand("land")
            if (!result.success) {
                logger.warning("Emergency land after $reason answered: ${result.message}")
            }
        } catch (exception: CancellationException) {
            throw exception
        } catch (exception: Exception) {
            logger.log(Level.WARNING, "Could not send emergency land after $reason", exception)
        }
    }

    private fun notifyPositionsLocked() {
        waitingQueue.forEachIndexed { index, pilot ->
            pilot.notify { onQueuePositionChanged(index + 1) }
        }
    }

    private class ActiveTurn(val pilot: Pilot, val token: String)

    /**
     * Cada piloto tiene su propia cola de avisos. Se encolan dentro del mutex
     * y se entregan en orden, así un QUEUE_POS antiguo nunca llega después
     * de un TURN_GRANTED.
     */
    private inner class Pilot(
        val username: String,
        val onTurnGranted: suspend (token: String, timeoutSec: Int) -> Unit,
        val onQueuePositionChanged: suspend (position: Int) -> Unit,
        val onTurnRevoked: suspend (reason: String) -> Unit
    ) {
        private val events = Channel<suspend Pilot.() -> Unit>(Channel.UNLIMITED)

        init {
            scope.launch {
                for (event in events) {
                    try {
                        event()
                    } catch (exception: CancellationException) {
                        throw exception
                    } catch (exception: Exception) {
                        logger.log(Level.WARNING, "Could not notify $username", exception)
                    }
                }
            }
        }

        fun notify(event: suspend Pilot.() -> Unit) {
            events.trySend(event)
        }

        fun close() {
            events.close()
        }
    }

    private companion object {
        const val TURN_SECONDS = 60
    }
}
