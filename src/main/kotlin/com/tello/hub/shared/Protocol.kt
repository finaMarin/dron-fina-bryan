package com.tello.hub.shared

/**
 * Convierte una trama "clave:valor;clave:valor" en un mapa.
 * Sirve tanto para la telemetría del Tello como para los mensajes del broker.
 */
fun parseFields(frame: String): Map<String, String> =
    frame.trim()
        .split(';')
        .mapNotNull { field ->
            val separator = field.indexOf(':')
            if (separator <= 0) null else field.substring(0, separator) to field.substring(separator + 1)
        }
        .toMap()

fun parseTelemetryData(frame: String): TelemetryData {
    val values = parseFields(frame)
    fun value(key: String): Int = values[key]?.toIntOrNull() ?: 0

    return TelemetryData(
        battery = value("bat"),
        altitude = value("h"),
        tempLow = value("templ"),
        tempHigh = value("temph"),
        speedX = value("vgx"),
        speedY = value("vgy"),
        speedZ = value("vgz"),
        rawFrame = frame.trim()
    )
}
