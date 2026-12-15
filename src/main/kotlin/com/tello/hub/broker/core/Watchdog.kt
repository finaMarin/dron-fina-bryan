package com.tello.hub.broker.core

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

/**
 * Temporizador del turno activo. TurnManager lo arranca y lo para siempre
 * dentro de su mutex, así que aquí no hace falta más sincronización.
 */
class Watchdog(
    private val scope: CoroutineScope,
    private val turnSeconds: Int
) {
    private var job: Job? = null

    @Volatile
    private var deadline = 0L

    fun start(onExpired: suspend () -> Unit) {
        stop()
        deadline = System.currentTimeMillis() + turnSeconds * 1000L
        job = scope.launch {
            delay(turnSeconds * 1000L)
            // onExpired acaba llamando a stop(), que cancelaría esta misma corrutina
            withContext(NonCancellable) { onExpired() }
        }
    }

    fun stop() {
        job?.cancel()
        job = null
        deadline = 0L
    }

    fun remainingSeconds(): Int {
        val millis = deadline - System.currentTimeMillis()
        return if (millis <= 0) 0 else ((millis + 999) / 1000).toInt()
    }
}
