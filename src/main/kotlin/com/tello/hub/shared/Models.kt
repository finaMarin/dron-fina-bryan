package com.tello.hub.shared

data class TelemetryData(
    val battery: Int,
    val altitude: Int,
    val tempLow: Int,
    val tempHigh: Int,
    val speedX: Int,
    val speedY: Int,
    val speedZ: Int,
    val rawFrame: String
)

data class HistoryEntry(
    val id: Int,
    val timestamp: String,
    val username: String,
    val command: String
)

data class ActivePilotInfo(val username: String, val remainingSeconds: Int)

data class QueueStatus(val activePilot: ActivePilotInfo?, val waitingQueue: List<String>)

data class CommandResult(val success: Boolean, val message: String)
