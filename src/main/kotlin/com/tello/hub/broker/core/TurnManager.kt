package com.tello.hub.broker.core

import com.tello.hub.shared.ActivePilotInfo
import com.tello.hub.shared.CommandResult
import com.tello.hub.shared.DroneGateway
import com.tello.hub.shared.HistoryEntry
import com.tello.hub.shared.QueueStatus
import com.tello.hub.shared.TurnController
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Instant
import java.util.ArrayDeque
import java.util.UUID

class TurnManager(
    private val droneGateway: DroneGateway,
    private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
) : TurnController {
    private val mutex = Mutex()
    private val waitingQueue = ArrayDeque<ClientRequest>()
    private val history = mutableListOf<HistoryEntry>()
    private val watchdog = Watchdog(scope) { reason ->
        revokeTurn(reason, stopWatchdog = false)
    }

    private var activeTurn: ActiveTurn? = null
    private var nextHistoryId = 1

    override suspend fun enqueueClient(
        username: String,
        onTurnGranted: suspend (token: String, timeoutSec: Int) -> Unit,
        onQueuePositionChanged: suspend (position: Int) -> Unit,
        onTurnRevoked: suspend (reason: String) -> Unit
    ) {
        val request = ClientRequest(
            username = username,
            onTurnGranted = onTurnGranted,
            onQueuePositionChanged = onQueuePositionChanged,
            onTurnRevoked = onTurnRevoked
        )
        val outcome = mutex.withLock {
            if (activeTurn == null) {
                val grant = request.toActiveTurn()
                activeTurn = grant
                watchdog.start()
                EnqueueOutcome(grant, null)
            } else {
                waitingQueue.addLast(request)
                EnqueueOutcome(null, waitingQueue.size)
            }
        }

        if (outcome.grant != null) {
            outcome.grant.request.onTurnGranted(outcome.grant.token, TURN_TIMEOUT_SECONDS)
        } else {
            request.onQueuePositionChanged(checkNotNull(outcome.position))
        }
    }

    override suspend fun executeCommand(
        username: String,
        token: String,
        command: String
    ): CommandResult = mutex.withLock {
        val currentTurn = activeTurn
        if (currentTurn == null || currentTurn.username != username || currentTurn.token != token ||
            currentTurn.disconnecting
        ) {
            return@withLock CommandResult(false, "No active turn for this username and token")
        }

        val result = droneGateway.sendCommand(command)
        history.add(
            HistoryEntry(
                id = nextHistoryId++,
                timestamp = Instant.now().toString(),
                username = username,
                command = command
            )
        )
        result
    }

    override suspend fun releaseTurn(username: String, token: String): Boolean =
        revokeTurn("RELEASED", username, token)

    override suspend fun onClientDisconnected(username: String) {
        var disconnectedTurn: ActiveTurn? = null
        val changedPositions = mutex.withLock {
            val iterator = waitingQueue.iterator()
            while (iterator.hasNext()) {
                if (iterator.next().username == username) {
                    iterator.remove()
                }
            }

            activeTurn?.takeIf { it.username == username }?.let {
                it.disconnecting = true
                disconnectedTurn = it
            }
            queuePositionUpdatesLocked()
        }
        notifyPositionChanges(changedPositions)

        disconnectedTurn?.let { turn ->
            watchdog.onPilotDisconnected(
                username = username,
                isActivePilot = true,
                droneGateway = droneGateway
            ) {
                revokeTurn(
                    reason = "DISCONNECTED",
                    expectedUsername = turn.username,
                    expectedToken = turn.token
                )
            }
        }
    }

    override suspend fun getQueueStatus(): QueueStatus = mutex.withLock {
        QueueStatus(
            activePilot = activeTurn?.let {
                ActivePilotInfo(it.username, watchdog.getRemainingSeconds())
            },
            waitingQueue = waitingQueue.map { it.username }
        )
    }

    override suspend fun getHistory(): List<HistoryEntry> = mutex.withLock {
        history.toList()
    }

    private suspend fun revokeTurn(
        reason: String,
        expectedUsername: String? = null,
        expectedToken: String? = null,
        stopWatchdog: Boolean = true
    ): Boolean {
        val transition = mutex.withLock {
            val previousTurn = activeTurn ?: return@withLock null
            if ((expectedUsername != null && previousTurn.username != expectedUsername) ||
                (expectedToken != null && previousTurn.token != expectedToken)
            ) {
                return@withLock null
            }

            activeTurn = null
            if (stopWatchdog) {
                watchdog.stop()
            }
            val nextTurn = promoteNextLocked()
            TurnTransition(previousTurn, nextTurn, queuePositionUpdatesLocked())
        } ?: return false

        transition.revoked.request.onTurnRevoked(reason)
        transition.granted?.request?.onTurnGranted(
            transition.granted.token,
            TURN_TIMEOUT_SECONDS
        )
        notifyPositionChanges(transition.positionUpdates)
        return true
    }

    private fun promoteNextLocked(): ActiveTurn? {
        val nextRequest = waitingQueue.pollFirst() ?: return null
        val nextTurn = nextRequest.toActiveTurn()
        activeTurn = nextTurn
        watchdog.start()
        return nextTurn
    }

    private fun queuePositionUpdatesLocked(): List<PositionUpdate> =
        waitingQueue.mapIndexed { index, request ->
            PositionUpdate(request, index + 1)
        }

    private suspend fun notifyPositionChanges(updates: List<PositionUpdate>) {
        for ((request, position) in updates) {
            request.onQueuePositionChanged(position)
        }
    }

    private fun ClientRequest.toActiveTurn() = ActiveTurn(
        username = username,
        token = UUID.randomUUID().toString(),
        request = this
    )

    private data class ClientRequest(
        val username: String,
        val onTurnGranted: suspend (token: String, timeoutSec: Int) -> Unit,
        val onQueuePositionChanged: suspend (position: Int) -> Unit,
        val onTurnRevoked: suspend (reason: String) -> Unit
    )

    private data class ActiveTurn(
        val username: String,
        val token: String,
        val request: ClientRequest,
        var disconnecting: Boolean = false
    )

    private data class PositionUpdate(val request: ClientRequest, val position: Int)

    private data class EnqueueOutcome(val grant: ActiveTurn?, val position: Int?)

    private data class TurnTransition(
        val revoked: ActiveTurn,
        val granted: ActiveTurn?,
        val positionUpdates: List<PositionUpdate>
    )

    private companion object {
        const val TURN_TIMEOUT_SECONDS = 60
    }
}
