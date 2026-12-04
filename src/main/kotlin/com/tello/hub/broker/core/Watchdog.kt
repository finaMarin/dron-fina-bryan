package com.tello.hub.broker.core

import com.tello.hub.shared.DroneGateway
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicInteger

class Watchdog(
    private val scope: CoroutineScope,
    private val onRevoked: suspend (reason: String) -> Unit
) {
    private val lock = Any()
    private val remainingSeconds = AtomicInteger(0)
    private var countdownJob: Job? = null
    private var generation = 0L

    fun start() {
        synchronized(lock) {
            generation += 1
            val currentGeneration = generation
            countdownJob?.cancel()
            remainingSeconds.set(TURN_TIMEOUT_SECONDS)
            countdownJob = scope.launch {
                for (second in TURN_TIMEOUT_SECONDS downTo 1) {
                    delay(1000L)
                    val expired = synchronized(lock) {
                        if (generation != currentGeneration) {
                            return@launch
                        }
                        remainingSeconds.set(second - 1)
                        if (second == 1) {
                            countdownJob = null
                        }
                        second == 1
                    }
                    if (expired) {
                        onRevoked("TIMEOUT")
                        return@launch
                    }
                }
            }
        }
    }

    fun stop() {
        synchronized(lock) {
            generation += 1
            countdownJob?.cancel()
            countdownJob = null
            remainingSeconds.set(0)
        }
    }

    fun getRemainingSeconds(): Int = remainingSeconds.get().coerceAtLeast(0)

    suspend fun onPilotDisconnected(
        username: String,
        isActivePilot: Boolean,
        droneGateway: DroneGateway,
        revokeCallback: suspend () -> Unit
    ) {
        if (isActivePilot) {
            try {
                droneGateway.sendCommand("land")
            } finally {
                revokeCallback()
            }
        }
    }

    private companion object {
        const val TURN_TIMEOUT_SECONDS = 60
    }
}
