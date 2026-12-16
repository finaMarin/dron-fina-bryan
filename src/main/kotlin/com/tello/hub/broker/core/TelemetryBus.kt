package com.tello.hub.broker.core

import com.tello.hub.shared.TelemetryData
import com.tello.hub.shared.TelemetryProvider
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import java.util.concurrent.atomic.AtomicReference

class TelemetryBus : TelemetryProvider {
    private val latestTelemetry = AtomicReference(
        TelemetryData(
            battery = 0,
            altitude = 0,
            tempLow = 0,
            tempHigh = 0,
            speedX = 0,
            speedY = 0,
            speedZ = 0,
            rawFrame = ""
        )
    )

    private val mutableTelemetryFlow = MutableSharedFlow<TelemetryData>(
        replay = 1,
        extraBufferCapacity = 64,
        onBufferOverflow = BufferOverflow.DROP_OLDEST
    )

    override val telemetryFlow = mutableTelemetryFlow.asSharedFlow()

    override fun getLatestTelemetry(): TelemetryData = latestTelemetry.get()

    override suspend fun publish(data: TelemetryData) {
        latestTelemetry.set(data)
        mutableTelemetryFlow.emit(data)
    }
}
