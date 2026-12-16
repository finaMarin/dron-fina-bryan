package com.tello.hub.shared

import kotlin.test.Test
import kotlin.test.assertEquals

class ProtocolTest {
    @Test
    fun `telemetry parser converts known fields and defaults malformed values`() {
        val telemetry = parseTelemetryData("bat:87;h:120;templ:41;temph:44;vgx:-2;vgy:nope;vgz:0")

        assertEquals(87, telemetry.battery)
        assertEquals(120, telemetry.altitude)
        assertEquals(41, telemetry.tempLow)
        assertEquals(44, telemetry.tempHigh)
        assertEquals(-2, telemetry.speedX)
        assertEquals(0, telemetry.speedY)
        assertEquals(0, telemetry.speedZ)
        assertEquals("bat:87;h:120;templ:41;temph:44;vgx:-2;vgy:nope;vgz:0", telemetry.rawFrame)
    }
}
