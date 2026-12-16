package com.tello.hub.shared

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.SharedFlow

interface DroneGateway {
    suspend fun sendCommand(command: String): CommandResult
    fun startTelemetryListener(scope: CoroutineScope)
    fun stop()
}

interface TurnController {
    suspend fun enqueueClient(
        username: String,
        onTurnGranted: suspend (token: String, timeoutSec: Int) -> Unit,
        onQueuePositionChanged: suspend (position: Int) -> Unit,
        onTurnRevoked: suspend (reason: String) -> Unit
    )

    suspend fun executeCommand(username: String, token: String, command: String): CommandResult
    suspend fun releaseTurn(username: String, token: String): Boolean
    suspend fun onClientDisconnected(username: String)
    suspend fun getQueueStatus(): QueueStatus
    suspend fun getHistory(): List<HistoryEntry>
}

interface TelemetryProvider {
    val telemetryFlow: SharedFlow<TelemetryData>
    fun getLatestTelemetry(): TelemetryData
    suspend fun publish(data: TelemetryData)
}
