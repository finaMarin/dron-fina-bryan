package com.tello.hub.client

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.io.BufferedReader
import java.io.IOException
import java.io.InputStreamReader
import java.io.OutputStreamWriter
import java.io.PrintWriter
import java.nio.charset.StandardCharsets
import java.security.GeneralSecurityException
import java.security.KeyStore
import java.security.cert.CertificateException
import java.security.cert.X509Certificate
import java.util.concurrent.atomic.AtomicReference
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLSocket
import javax.net.ssl.TrustManager
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

fun main(args: Array<String>) = runBlocking {
    val host = args.getOrNull(0) ?: DEFAULT_HOST
    val port = args.getOrNull(1)?.toIntOrNull() ?: if (args.size < 2) {
        DEFAULT_PORT
    } else {
        throw IllegalArgumentException("El puerto debe ser un número entre 1 y 65535")
    }
    require(port in 1..65535) { "El puerto debe estar entre 1 y 65535" }
    require(args.size <= 2) { "Uso: ClientMainKt [host] [port]" }

    connectAndRun(host, port)
}

private suspend fun connectAndRun(host: String, port: Int) {
    val sslContext = createDevelopmentSslContext()
    val socket = sslContext.socketFactory.createSocket(host, port) as SSLSocket
    socket.sslParameters = socket.sslParameters.apply {
        endpointIdentificationAlgorithm = "HTTPS"
    }

    socket.use { sslSocket ->
        sslSocket.startHandshake()
        val reader = BufferedReader(
            InputStreamReader(sslSocket.inputStream, StandardCharsets.UTF_8)
        )
        val writer = PrintWriter(
            OutputStreamWriter(sslSocket.outputStream, StandardCharsets.UTF_8),
            true
        )

        print("Usuario: ")
        val username = readLine() ?: return
        val password = readPassword()
        writer.println("AUTH:user=$username;pass=$password")

        val authResponse = reader.readLine()
        if (authResponse == null) {
            println("El servidor cerró la conexión durante la autenticación.")
            return
        }
        if (authResponse.startsWith("AUTH_ERR")) {
            println("Autenticación rechazada: $authResponse")
            return
        }
        if (!authResponse.startsWith("AUTH_OK")) {
            println("Respuesta de autenticación inesperada: $authResponse")
            return
        }

        println("Autenticado como $username. Inicias en Modo Observador.")
        val token = AtomicReference<String?>(null)

        coroutineScope {
            val receiverJob = launch(Dispatchers.IO) {
                receiveMessages(reader, sslSocket, token)
            }
            try {
                while (receiverJob.isActive) {
                    print("> ")
                    val input = readLine()?.trim() ?: break
                    when {
                        input == "exit" -> break
                        input == "release" -> {
                            val currentToken = token.get()
                            if (currentToken == null) {
                                println("No tienes un turno activo que liberar.")
                            } else {
                                writer.println("RELEASE;TOKEN:$currentToken")
                            }
                        }

                        input in FLIGHT_COMMANDS -> {
                            val currentToken = token.get()
                            if (currentToken == null) {
                                println("Modo Observador: no puedes enviar órdenes de vuelo.")
                            } else {
                                writer.println("COMMAND:$input;TOKEN:$currentToken")
                            }
                        }

                        input.isNotEmpty() -> println(
                            "Orden no reconocida. Usa una orden de vuelo, release o exit."
                        )
                    }
                }
            } finally {
                sslSocket.close()
                receiverJob.cancelAndJoin()
            }
        }
    }
}

private suspend fun receiveMessages(
    reader: BufferedReader,
    socket: SSLSocket,
    token: AtomicReference<String?>
) {
    try {
        while (currentCoroutineContext().isActive) {
            val line = try {
                reader.readLine()
            } catch (exception: IOException) {
                if (socket.isClosed) {
                    return
                }
                throw exception
            } ?: return

            when {
                line.startsWith("TELEMETRY:") -> printTelemetrySummary(line.substringAfter(':'))
                line.startsWith("QUEUE_POS:") -> {
                    token.set(null)
                    println("Modo Observador. Posición en cola: ${line.substringAfter(':')}")
                }

                line.startsWith("TURN_GRANTED;") -> {
                    val fields = line.substringAfter(';')
                        .split(';')
                        .mapNotNull { field ->
                            val separator = field.indexOf(':')
                            if (separator <= 0) {
                                null
                            } else {
                                field.substring(0, separator) to field.substring(separator + 1)
                            }
                        }
                        .toMap()
                    val grantedToken = fields["TOKEN"]
                    val timeout = fields["TIMEOUT"]
                    if (grantedToken != null) {
                        token.set(grantedToken)
                        println("Turno concedido: Modo Piloto Activo por ${timeout ?: "?"} segundos.")
                    } else {
                        println("Respuesta TURN_GRANTED inválida: falta el token.")
                    }
                }

                line.startsWith("TURN_REVOKED:") -> {
                    token.set(null)
                    println("Turno revocado. Modo Observador: ${line.substringAfter(':')}")
                }

                line.startsWith("CMD_OK:") -> println("Orden completada: ${line.substringAfter(':')}")
                line.startsWith("CMD_ERR:") -> println("Error en la orden: ${line.substringAfter(':')}")
                else -> println("Mensaje del servidor: $line")
            }
        }
    }
}

private fun printTelemetrySummary(frame: String) {
    val values = frame.split(';')
        .mapNotNull { field ->
            val separator = field.indexOf(':')
            if (separator <= 0) {
                null
            } else {
                field.substring(0, separator) to field.substring(separator + 1)
            }
        }
        .toMap()
    val battery = values["bat"]?.toIntOrNull() ?: 0
    val altitude = values["h"]?.toIntOrNull() ?: 0
    println("Telemetría: batería $battery%, altura ${altitude}cm")
}

private fun readPassword(): String {
    val console = System.console()
    if (console != null) {
        return String(console.readPassword("Contraseña: "))
    }

    print("Contraseña: ")
    return readLine() ?: ""
}

private fun createDevelopmentSslContext(): SSLContext {
    val trustManagerFactory = TrustManagerFactory.getInstance(
        TrustManagerFactory.getDefaultAlgorithm()
    )
    trustManagerFactory.init(null as KeyStore?)
    val systemTrustManager = trustManagerFactory.trustManagers
        .filterIsInstance<X509TrustManager>()
        .firstOrNull()
        ?: error("No se encontró un X509TrustManager del sistema")

    val developmentTrustManager = object : X509TrustManager {
        override fun checkClientTrusted(chain: Array<out X509Certificate>, authType: String) {
            systemTrustManager.checkClientTrusted(chain, authType)
        }

        override fun checkServerTrusted(chain: Array<out X509Certificate>, authType: String) {
            try {
                systemTrustManager.checkServerTrusted(chain, authType)
            } catch (untrustedException: CertificateException) {
                val certificate = chain.singleOrNull()
                    ?: throw untrustedException
                if (certificate.subjectX500Principal != certificate.issuerX500Principal) {
                    throw untrustedException
                }
                try {
                    certificate.checkValidity()
                    certificate.verify(certificate.publicKey)
                } catch (invalidCertificate: CertificateException) {
                    untrustedException.addSuppressed(invalidCertificate)
                    throw untrustedException
                } catch (invalidSignature: GeneralSecurityException) {
                    untrustedException.addSuppressed(invalidSignature)
                    throw untrustedException
                }
            }
        }

        override fun getAcceptedIssuers(): Array<X509Certificate> =
            systemTrustManager.acceptedIssuers
    }

    return SSLContext.getInstance("TLS").apply {
        init(null, arrayOf<TrustManager>(developmentTrustManager), null)
    }
}

private const val DEFAULT_HOST = "localhost"
private const val DEFAULT_PORT = 9000
private val FLIGHT_COMMANDS = setOf(
    "takeoff",
    "land",
    "up 30",
    "down 30",
    "left 30",
    "right 30",
    "forward 50",
    "back 50",
    "cw 90",
    "ccw 90"
)
