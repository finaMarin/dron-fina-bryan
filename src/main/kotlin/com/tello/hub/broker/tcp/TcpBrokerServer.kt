package com.tello.hub.broker.tcp

import com.tello.hub.broker.security.PasswordHasher
import com.tello.hub.broker.security.SslContextFactory
import com.tello.hub.shared.TelemetryProvider
import com.tello.hub.shared.TurnController
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import java.io.IOException
import java.net.SocketException
import java.nio.file.Path
import java.nio.file.Paths
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentMap
import java.util.logging.Level
import java.util.logging.Logger
import javax.net.ssl.SSLServerSocket
import javax.net.ssl.SSLSocket

class TcpBrokerServer(
    private val sslContextFactory: SslContextFactory,
    private val turnController: TurnController,
    private val telemetryProvider: TelemetryProvider,
    private val passwordHasher: PasswordHasher,
    private val port: Int = DEFAULT_PORT,
    private val credentialsFile: Path = DEFAULT_CREDENTIALS_FILE,
    private val logger: Logger = Logger.getLogger(TcpBrokerServer::class.java.name)
) {
    private val lifecycleLock = Any()
    private val rootJob = SupervisorJob()
    private val scope = CoroutineScope(rootJob + Dispatchers.IO)
    private val sessions: ConcurrentMap<UUID, RunningSession> = ConcurrentHashMap()
    private val authenticatedUsernames = ConcurrentHashMap.newKeySet<String>()
    private val credentials = CredentialStore.load(credentialsFile)

    @Volatile
    private var serverSocket: SSLServerSocket? = null

    @Volatile
    private var acceptJob: Job? = null

    private var stopped = false

    init {
        require(port in 1..MAX_PORT) { "port must be between 1 and 65535" }
    }

    fun start() {
        synchronized(lifecycleLock) {
            check(!stopped) { "A stopped TCP broker server cannot be restarted" }
            check(serverSocket == null) { "TCP broker server is already running" }

            val socket = sslContextFactory.createServerSocket(port)
            serverSocket = socket
            logger.info("Secure TCP Broker listening on port ${socket.localPort}")
            acceptJob = scope.launch {
                acceptConnections(socket)
            }
        }
    }

    suspend fun stop() {
        val listener: SSLServerSocket?
        val accepting: Job?
        synchronized(lifecycleLock) {
            if (stopped) return
            stopped = true
            listener = serverSocket
            serverSocket = null
            accepting = acceptJob
            acceptJob = null
        }

        try {
            listener?.close()
        } catch (exception: IOException) {
            logger.log(Level.WARNING, "Error closing the TCP listening socket", exception)
        }

        accepting?.cancelAndJoin()

        val activeSessions = sessions.values.toList()
        activeSessions.forEach { runningSession ->
            runningSession.session.close()
            runningSession.job.cancel()
        }
        activeSessions.map { it.job }.joinAll()

        rootJob.cancelAndJoin()
        logger.info("Secure TCP Broker stopped")
    }

    private suspend fun acceptConnections(listener: SSLServerSocket) {
        while (listener.isBound && !listener.isClosed) {
            val clientSocket = try {
                listener.accept() as SSLSocket
            } catch (exception: SocketException) {
                if (!listener.isClosed) {
                    logger.log(Level.SEVERE, "TCP accept failed", exception)
                }
                break
            } catch (exception: IOException) {
                if (!listener.isClosed) {
                    logger.log(Level.SEVERE, "TCP accept failed", exception)
                }
                break
            }

            logger.info("TLS client connected from ${clientSocket.remoteSocketAddress}")
            launchSession(clientSocket)
        }
    }

    private fun launchSession(socket: SSLSocket) {
        val sessionId = UUID.randomUUID()
        val session = ClientSession(
            socket = socket,
            credentials = credentials,
            passwordHasher = passwordHasher,
            turnController = turnController,
            telemetryProvider = telemetryProvider,
            logger = logger,
            claimUsername = { username -> authenticatedUsernames.add(username) },
            releaseUsername = { username -> authenticatedUsernames.remove(username) }
        )

        val job = scope.launch(
            context = Dispatchers.IO,
            start = kotlinx.coroutines.CoroutineStart.LAZY
        ) {
            try {
                session.run()
            } catch (cancellation: CancellationException) {
                throw cancellation
            } catch (exception: Exception) {
                logger.log(Level.WARNING, "Client session failed", exception)
            } finally {
                session.close()
                sessions.remove(sessionId)
                logger.info("TLS client disconnected from ${socket.remoteSocketAddress}")
            }
        }
        sessions[sessionId] = RunningSession(session, job)
        job.start()
    }

    private data class RunningSession(
        val session: ClientSession,
        val job: Job
    )

    companion object {
        const val DEFAULT_PORT = 9000
        private const val MAX_PORT = 65535
        private val DEFAULT_CREDENTIALS_FILE: Path = Paths.get("config", "users.db")
    }
}
