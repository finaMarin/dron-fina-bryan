package com.tello.hub.broker.api

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import com.tello.hub.shared.HistoryEntry
import com.tello.hub.shared.QueueStatus
import com.tello.hub.shared.TelemetryData
import com.tello.hub.shared.TelemetryProvider
import com.tello.hub.shared.TurnController
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets

class RestApiServer(
    private val turnController: TurnController,
    private val telemetryProvider: TelemetryProvider,
    private val port: Int = 8080
) {
    private var httpServer: HttpServer? = null

    @Synchronized
    fun start() {
        if (httpServer != null) {
            return
        }

        val server = HttpServer.create(InetSocketAddress(port), 0)
        server.createContext("/") { exchange -> handleRequest(exchange) }
        server.start()
        httpServer = server
    }

    @Synchronized
    fun stop() {
        httpServer?.stop(0)
        httpServer = null
    }

    private fun handleRequest(exchange: HttpExchange) {
        val response = when (exchange.requestURI.path) {
            "/api/v1/queue" -> {
                if (exchange.requestMethod != "GET") {
                    HttpResponse(405, """{"error":"Method not allowed"}""")
                } else {
                    val status = runBlocking(Dispatchers.IO) {
                        turnController.getQueueStatus()
                    }
                    HttpResponse(200, status.toJson())
                }
            }

            "/api/v1/history" -> {
                if (exchange.requestMethod != "GET") {
                    HttpResponse(405, """{"error":"Method not allowed"}""")
                } else {
                    val history = runBlocking(Dispatchers.IO) {
                        turnController.getHistory()
                    }
                    HttpResponse(200, history.toJson())
                }
            }

            "/api/v1/telemetry" -> {
                if (exchange.requestMethod != "GET") {
                    HttpResponse(405, """{"error":"Method not allowed"}""")
                } else {
                    HttpResponse(200, telemetryProvider.getLatestTelemetry().toJson())
                }
            }

            else -> HttpResponse(404, """{"error":"Not found"}""")
        }

        val responseBytes = response.body.toByteArray(StandardCharsets.UTF_8)
        exchange.responseHeaders.set("Content-Type", JSON_CONTENT_TYPE)
        exchange.sendResponseHeaders(response.status, responseBytes.size.toLong())
        exchange.responseBody.use { output ->
            output.write(responseBytes)
        }
    }

    private fun QueueStatus.toJson(): String = buildString {
        append("{\"activePilot\":")
        val pilot = activePilot
        if (pilot == null) {
            append("null")
        } else {
            append("{\"username\":")
            appendJsonString(pilot.username)
            append(",\"remainingSeconds\":")
            append(pilot.remainingSeconds)
            append('}')
        }

        append(",\"waitingQueue\":[")
        waitingQueue.forEachIndexed { index, username ->
            if (index > 0) {
                append(',')
            }
            appendJsonString(username)
        }
        append("]}")
    }

    private fun List<HistoryEntry>.toJson(): String = buildString {
        append('[')
        forEachIndexed { index, entry ->
            if (index > 0) {
                append(',')
            }
            append("{\"id\":")
            append(entry.id)
            append(",\"timestamp\":")
            appendJsonString(entry.timestamp)
            append(",\"username\":")
            appendJsonString(entry.username)
            append(",\"command\":")
            appendJsonString(entry.command)
            append('}')
        }
        append(']')
    }

    private fun TelemetryData.toJson(): String = buildString {
        append("{\"battery\":")
        append(battery)
        append(",\"altitude\":")
        append(altitude)
        append(",\"temperatures\":{\"low\":")
        append(tempLow)
        append(",\"high\":")
        append(tempHigh)
        append("},\"speed\":{\"x\":")
        append(speedX)
        append(",\"y\":")
        append(speedY)
        append(",\"z\":")
        append(speedZ)
        append("}}")
    }

    private fun StringBuilder.appendJsonString(value: String) {
        append('"')
        for (character in value) {
            when (character) {
                '"' -> append("\\\"")
                '\\' -> append("\\\\")
                '\b' -> append("\\b")
                '\u000C' -> append("\\f")
                '\n' -> append("\\n")
                '\r' -> append("\\r")
                '\t' -> append("\\t")
                else -> {
                    if (character < ' ') {
                        append("\\u")
                        append(character.code.toString(16).padStart(4, '0'))
                    } else {
                        append(character)
                    }
                }
            }
        }
        append('"')
    }

    private data class HttpResponse(val status: Int, val body: String)

    private companion object {
        const val JSON_CONTENT_TYPE = "application/json; charset=utf-8"
    }
}
