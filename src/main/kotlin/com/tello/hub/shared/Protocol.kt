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
