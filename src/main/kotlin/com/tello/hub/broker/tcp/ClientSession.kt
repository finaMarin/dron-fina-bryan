package com.tello.hub.broker.tcp

import com.tello.hub.broker.security.PasswordHasher
import com.tello.hub.shared.TelemetryData
import com.tello.hub.shared.TelemetryProvider
import com.tello.hub.shared.TurnController
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.net.SocketTimeoutException
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import java.util.logging.Level
import java.util.logging.Logger
import javax.net.ssl.SSLSocket

internal data class UserCredential(
    val saltHex: String,
    val hashHex: String
)

internal object CredentialStore {
    fun load(path: java.nio.file.Path): Map<String, UserCredential> {
        require(java.nio.file.Files.isRegularFile(path)) {
            "Credential file not found at $path"
        }
        val records = LinkedHashMap<String, UserCredential>()
        java.nio.file.Files.newBufferedReader(path, StandardCharsets.UTF_8).useLines { lines ->
            lines.forEachIndexed { index, rawLine ->
                val line = rawLine.trim()
                if (line.isEmpty() || line.startsWith("#")) return@forEachIndexed

                val fields = line.split(':')
                require(
                    fields.size == 3 &&
                        USERNAME_PATTERN.matches(fields[0]) &&
                        fields[1].matches(HEX_SALT_PATTERN) &&
                        fields[2].matches(HEX_HASH_PATTERN)
                ) {
                    "Invalid credential record at $path:${index + 1}; expected username:saltHex:hashSha256Hex"
                }
                require(records.putIfAbsent(fields[0], UserCredential(fields[1], fields[2])) == null) {
                    "Duplicate username in credential file at $path:${index + 1}"
                }
            }
        }
        return records
    }
    private val USERNAME_PATTERN = Regex("[A-Za-z0-9._-]{1,64}")
    private val HEX_SALT_PATTERN = Regex("[0-9a-fA-F]{32}")
    private val HEX_HASH_PATTERN = Regex("[0-9a-fA-F]{64}")
}

internal class ClientSession(
    private val socket: SSLSocket,
    private val credentials: Map<String, UserCredential>,
    private val passwordHasher: PasswordHasher,
    private val turnController: TurnController,
    private val telemetryProvider: TelemetryProvider,
    private val logger: Logger,
    private val claimUsername: (String) -> Boolean,
    private val releaseUsername: (String) -> Boolean
) {
    private val outputMutex = Mutex()
    private val closed = AtomicBoolean(false)
    private val activeToken = AtomicReference<String?>(null)
    private val username = AtomicReference<String?>(null)
    private val dummySalt = "00000000000000000000000000000000"
    private val dummyHash = "0000000000000000000000000000000000000000000000000000000000000000"

    @Volatile
    private var turnEnqueued = false

    @Volatile
    private var telemetryJob: Job? = null

    suspend fun run() = coroutineScope {
        var authenticated = false
        try {
            withContext(Dispatchers.IO) {
                socket.soTimeout = AUTHENTICATION_TIMEOUT_MILLIS
                socket.startHandshake()
            }

            val input = socket.inputStream
            val authLine = withContext(Dispatchers.IO) { readLine(input) }
            if (authLine == null) {
                return@coroutineScope
            }

            val authentication = parseAuthentication(authLine)
            if (authentication == null) {
                sendLine("AUTH_ERR:MALFORMED_REQUEST")
                return@coroutineScope
            }

            val (requestedUsername, suppliedPassword) = authentication
            if (!authenticate(requestedUsername, suppliedPassword)) {
                sendLine("AUTH_ERR:INVALID_CREDENTIALS")
                return@coroutineScope
            }

            if (!claimUsername(requestedUsername)) {
                sendLine("AUTH_ERR:SESSION_ALREADY_ACTIVE")
                return@coroutineScope
            }

            username.set(requestedUsername)
            authenticated = true
            withContext(Dispatchers.IO) {
                socket.soTimeout = 0
            }
            sendLine("AUTH_OK")
            startTelemetryCollector(this)
            enqueueForTurn(requestedUsername)

            while (!closed.get()) {
                val line = withContext(Dispatchers.IO) { readLine(input) } ?: break
                handleMessage(line)
            }
        } catch (exception: SocketTimeoutException) {
            logger.info("TLS client did not authenticate before the timeout")
        } catch (exception: CancellationException) {
            throw exception
        } catch (exception: IOException) {
            if (!closed.get()) {
                logger.log(Level.INFO, "TLS client connection ended unexpectedly", exception)
            }
        } finally {
            close()
            telemetryJob?.cancelAndJoin()
            if (authenticated) {
                val authenticatedUsername = username.getAndSet(null)
                if (authenticatedUsername != null) {
                    try {
                        if (turnEnqueued) {
                            turnController.onClientDisconnected(authenticatedUsername)
                        }
                    } catch (exception: Exception) {
                        logger.log(Level.WARNING, "Could not notify turn controller of disconnect", exception)
                    } finally {
                        releaseUsername(authenticatedUsername)
                    }
                }
            }
        }
    }

    fun close() {
        if (closed.compareAndSet(false, true)) {
            try {
                socket.close()
            } catch (exception: IOException) {
                logger.log(Level.FINE, "Error closing client socket", exception)
            }
        }
    }

    private fun authenticate(requestedUsername: String, suppliedPassword: String): Boolean {
        val credential = credentials[requestedUsername]
        val password = suppliedPassword.toCharArray()
        return try {
            val salt = credential?.saltHex ?: dummySalt
            val expectedHash = credential?.hashHex ?: dummyHash
            val passwordMatches = passwordHasher.verifyPassword(password, salt, expectedHash)
            credential != null && passwordMatches
        } finally {
            password.fill('\u0000')
        }
    }

    private suspend fun enqueueForTurn(authenticatedUsername: String) {
        turnEnqueued = true
        turnController.enqueueClient(
            username = authenticatedUsername,
            onTurnGranted = { token, timeoutSec ->
                activeToken.set(token)
                sendNotification("TURN_GRANTED;TOKEN:$token;TIMEOUT:$timeoutSec")
            },
            onQueuePositionChanged = { position ->
                activeToken.set(null)
                sendNotification("QUEUE_POS:$position")
            },
            onTurnRevoked = { reason ->
                activeToken.set(null)
                sendNotification("TURN_REVOKED:${safeField(reason)}")
            }
        )
    }

    private suspend fun sendNotification(message: String) {
        try {
            sendLine(message)
        } catch (exception: IOException) {
            if (!closed.get()) {
                logger.log(Level.INFO, "Could not notify a disconnected client", exception)
            }
            close()
        }
    }

    private fun startTelemetryCollector(sessionScope: CoroutineScope) {
        telemetryJob = sessionScope.launch(Dispatchers.IO) {
            try {
                telemetryProvider.telemetryFlow.collect { telemetry ->
                    sendLine("TELEMETRY:${telemetryFrame(telemetry)}")
                }
            } catch (cancellation: CancellationException) {
                throw cancellation
            } catch (exception: IOException) {
                if (!closed.get()) {
                    logger.log(Level.INFO, "Telemetry delivery failed for a disconnected client", exception)
                    close()
                }
            }
        }
    }

    private suspend fun handleMessage(line: String) {
        when {
            line.startsWith("COMMAND:") -> handleCommand(line)
            line.startsWith("RELEASE;TOKEN:") -> handleRelease(line)
            else -> sendLine("ERROR:UNKNOWN_MESSAGE")
        }
    }

    private suspend fun handleCommand(line: String) {
        val authenticatedUsername = username.get()
        if (authenticatedUsername == null) {
            sendLine("CMD_ERR:NOT_AUTHENTICATED")
            return
        }

        val tokenSeparator = line.lastIndexOf(TOKEN_FIELD)
        if (tokenSeparator <= COMMAND_PREFIX.length) {
            sendLine("CMD_ERR:MALFORMED_REQUEST")
            return
        }

        val command = line.substring(COMMAND_PREFIX.length, tokenSeparator)
        val token = line.substring(tokenSeparator + TOKEN_FIELD.length)
        if (!isValidCommand(command) || !isValidToken(token)) {
            sendLine("CMD_ERR:MALFORMED_REQUEST")
            return
        }

        if (activeToken.get() != token) {
            sendLine("CMD_ERR:INVALID_TOKEN")
            return
        }

        val result = try {
            turnController.executeCommand(authenticatedUsername, token, command)
        } catch (exception: CancellationException) {
            throw exception
        } catch (exception: Exception) {
            logger.log(Level.WARNING, "Turn controller failed to execute a client command", exception)
            sendLine("CMD_ERR:COMMAND_FAILED")
            return
        }

        if (result.success) {
            sendLine("CMD_OK:${safeField(result.message)}")
        } else {
            val reason = if (result.message.startsWith(NO_ACTIVE_TURN_MESSAGE)) {
                "INVALID_TOKEN"
            } else {
                safeField(result.message)
            }
            sendLine("CMD_ERR:$reason")
        }
    }

    private suspend fun handleRelease(line: String) {
        val authenticatedUsername = username.get()
        if (authenticatedUsername == null) {
            sendLine("RELEASE_ERR:NOT_AUTHENTICATED")
            return
        }

        val token = line.substring(RELEASE_PREFIX.length)
        if (!isValidToken(token) || activeToken.get() != token) {
            sendLine("RELEASE_ERR:INVALID_TOKEN")
            return
        }

        val released = try {
            turnController.releaseTurn(authenticatedUsername, token)
        } catch (exception: CancellationException) {
            throw exception
        } catch (exception: Exception) {
            logger.log(Level.WARNING, "Turn controller failed to release a turn", exception)
            sendLine("RELEASE_ERR:RELEASE_FAILED")
            return
        }

        if (released) {
            sendLine("RELEASE_OK")
        } else {
            activeToken.compareAndSet(token, null)
            sendLine("RELEASE_ERR:INVALID_TOKEN")
        }
    }

    private suspend fun sendLine(message: String) {
        if (closed.get()) {
            throw IOException("Client socket is closed")
        }
        require('\n' !in message && '\r' !in message) { "Protocol messages must occupy one line" }
        outputMutex.withLock {
            withContext(Dispatchers.IO) {
                socket.outputStream.write(message.toByteArray(StandardCharsets.UTF_8))
                socket.outputStream.write(LINE_FEED)
                socket.outputStream.flush()
            }
        }
    }

    private fun parseAuthentication(line: String): Pair<String, String>? {
        if (!line.startsWith(AUTH_PREFIX)) return null
        val passwordSeparator = line.indexOf(PASSWORD_FIELD, AUTH_PREFIX.length)
        if (passwordSeparator < 0) return null

        val requestedUsername = line.substring(AUTH_PREFIX.length, passwordSeparator)
        val password = line.substring(passwordSeparator + PASSWORD_FIELD.length)
        if (!USERNAME_PATTERN.matches(requestedUsername) || password.length > MAX_PASSWORD_CHARS) {
            return null
        }
        return requestedUsername to password
    }

    private suspend fun readLine(input: java.io.InputStream): String? {
        val bytes = ByteArrayOutputStream()
        while (true) {
            val nextByte = input.read()
            if (nextByte == -1) {
                if (bytes.size() == 0) return null
                throw IOException("Protocol line ended without a newline")
            }
            if (nextByte == '\n'.code) break
            if (bytes.size() >= MAX_LINE_BYTES) {
                throw IOException("Protocol line exceeds the maximum length")
            }
            bytes.write(nextByte)
        }

        val lineBytes = bytes.toByteArray()
        val contentLength = if (lineBytes.lastOrNull() == '\r'.code.toByte()) {
            lineBytes.size - 1
        } else {
            lineBytes.size
        }
        return try {
            StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(lineBytes, 0, contentLength))
                .toString()
        } catch (exception: java.nio.charset.CharacterCodingException) {
            throw IOException("Protocol line is not valid UTF-8", exception)
        }
    }

    private fun isValidCommand(command: String): Boolean =
        command.length <= MAX_COMMAND_CHARS && VALID_COMMAND_PATTERN.matches(command)

    private fun isValidToken(token: String): Boolean =
        try {
            UUID.fromString(token).toString().equals(token, ignoreCase = true)
        } catch (_: IllegalArgumentException) {
            false
        }

    private fun telemetryFrame(telemetry: TelemetryData): String {
        val raw = telemetry.rawFrame
        if (raw.isNotBlank() && raw.none { it == '\r' || it == '\n' }) {
            return raw
        }
        return "bat:${telemetry.battery};h:${telemetry.altitude};" +
            "templ:${telemetry.tempLow};temph:${telemetry.tempHigh};" +
            "vgx:${telemetry.speedX};vgy:${telemetry.speedY};vgz:${telemetry.speedZ}"
    }

    private fun safeField(value: String): String =
        value.replace('\r', ' ').replace('\n', ' ').take(MAX_RESPONSE_CHARS)

    companion object {
        private const val AUTH_PREFIX = "AUTH:user="
        private const val PASSWORD_FIELD = ";pass="
        private const val COMMAND_PREFIX = "COMMAND:"
        private const val RELEASE_PREFIX = "RELEASE;TOKEN:"
        private const val TOKEN_FIELD = ";TOKEN:"
        private const val NO_ACTIVE_TURN_MESSAGE = "No active turn"
        private const val AUTHENTICATION_TIMEOUT_MILLIS = 30_000
        private const val MAX_LINE_BYTES = 8_192
        private const val MAX_PASSWORD_CHARS = 1_024
        private const val MAX_COMMAND_CHARS = 256
        private const val MAX_RESPONSE_CHARS = 512
        private const val LINE_FEED = 0x0A
        private val USERNAME_PATTERN = Regex("[A-Za-z0-9._-]{1,64}")
        private val VALID_COMMAND_PATTERN = Regex("[A-Za-z]+(?: [0-9]{1,3})?")
    }
}
