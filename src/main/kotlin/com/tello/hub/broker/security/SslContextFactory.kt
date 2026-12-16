package com.tello.hub.broker.security

import java.io.Closeable
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.security.GeneralSecurityException
import java.security.KeyStore
import java.security.SecureRandom
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLParameters
import javax.net.ssl.SSLServerSocket
import javax.net.ssl.SSLSocket
import javax.net.ssl.TrustManagerFactory

class SslContextFactory(
    private val keyStorePath: Path = configuredKeyStorePath(),
    private val trustStorePath: Path? = configuredTrustStorePath(),
    private val keyStorePasswordProvider: () -> CharArray = {
        requiredEnvironmentPassword(KEYSTORE_PASSWORD_ENV)
    },
    private val keyPasswordProvider: () -> CharArray? = {
        optionalEnvironmentPassword(KEY_PASSWORD_ENV)
    },
    private val trustStorePasswordProvider: () -> CharArray? = {
        optionalEnvironmentPassword(TRUSTSTORE_PASSWORD_ENV)
    }
) {
    private val serverContext: SSLContext by lazy(LazyThreadSafetyMode.SYNCHRONIZED) {
        createServerContext()
    }

    private val clientContext: SSLContext by lazy(LazyThreadSafetyMode.SYNCHRONIZED) {
        createClientContext()
    }

    fun createServerSocket(
        port: Int,
        backlog: Int = DEFAULT_BACKLOG,
        bindAddress: InetAddress? = null
    ): SSLServerSocket {
        require(port in 0..MAX_PORT) { "port must be between 0 and 65535" }
        require(backlog > 0) { "backlog must be positive" }

        val socket = serverContext.serverSocketFactory.createServerSocket() as SSLServerSocket
        try {
            socket.enabledProtocols = secureProtocols(socket.supportedProtocols)
            socket.bind(InetSocketAddress(bindAddress, port), backlog)
            return socket
        } catch (exception: IOException) {
            closeAfterFailure(socket, exception)
            throw exception
        } catch (exception: RuntimeException) {
            closeAfterFailure(socket, exception)
            throw exception
        }
    }

    fun createClientSocket(host: String, port: Int): SSLSocket {
        require(host.isNotBlank()) { "host must not be blank" }
        require(port in 1..MAX_PORT) { "port must be between 1 and 65535" }

        val socket = clientContext.socketFactory.createSocket(host, port) as SSLSocket
        try {
            socket.enabledProtocols = secureProtocols(socket.supportedProtocols)
            val parameters: SSLParameters = socket.sslParameters
            parameters.endpointIdentificationAlgorithm = HOSTNAME_VERIFICATION
            socket.sslParameters = parameters
            socket.startHandshake()
            return socket
        } catch (exception: IOException) {
            closeAfterFailure(socket, exception)
            throw exception
        } catch (exception: RuntimeException) {
            closeAfterFailure(socket, exception)
            throw exception
        }
    }

    private fun createServerContext(): SSLContext {
        val storePassword = keyStorePasswordProvider()
        var keyPassword: CharArray? = null

        try {
            require(storePassword.isNotEmpty()) { "$KEYSTORE_PASSWORD_ENV must not be empty" }
            val keyStore = loadKeyStore(keyStorePath, storePassword)

            val selectedKeyPassword = keyPasswordProvider() ?: storePassword.copyOf()
            keyPassword = selectedKeyPassword
            require(selectedKeyPassword.isNotEmpty()) { "$KEY_PASSWORD_ENV must not be empty" }
            val keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
            keyManagerFactory.init(keyStore, selectedKeyPassword)

            return SSLContext.getInstance(TLS_PROTOCOL).apply {
                init(keyManagerFactory.keyManagers, null, SecureRandom())
            }
        } catch (exception: IOException) {
            throw IllegalStateException("Could not read TLS keystore at $keyStorePath", exception)
        } catch (exception: GeneralSecurityException) {
            throw IllegalStateException("Could not initialize the TLS server context", exception)
        } finally {
            storePassword.fill('\u0000')
            keyPassword?.fill('\u0000')
        }
    }

    private fun createClientContext(): SSLContext {
        val configuredTrustStorePath = trustStorePath
        val path = configuredTrustStorePath ?: keyStorePath
        val password = if (configuredTrustStorePath == null) {
            keyStorePasswordProvider()
        } else {
            trustStorePasswordProvider()
                ?: throw IllegalStateException(
                    "Set $TRUSTSTORE_PASSWORD_ENV when $TRUSTSTORE_PATH_ENV is configured"
                )
        }

        try {
            require(password.isNotEmpty()) { "TLS truststore password must not be empty" }
            val trustStore = loadKeyStore(path, password)
            val trustManagerFactory = TrustManagerFactory.getInstance(
                TrustManagerFactory.getDefaultAlgorithm()
            )
            trustManagerFactory.init(trustStore)

            return SSLContext.getInstance(TLS_PROTOCOL).apply {
                init(null, trustManagerFactory.trustManagers, SecureRandom())
            }
        } catch (exception: IOException) {
            throw IllegalStateException("Could not read TLS truststore at $path", exception)
        } catch (exception: GeneralSecurityException) {
            throw IllegalStateException("Could not initialize the TLS client context", exception)
        } finally {
            password.fill('\u0000')
        }
    }

    private fun loadKeyStore(path: Path, password: CharArray): KeyStore {
        check(Files.isRegularFile(path)) {
            "JKS file not found at $path; create it with keytool before starting TLS"
        }
        val keyStore = KeyStore.getInstance(KEYSTORE_TYPE)
        Files.newInputStream(path).use { input ->
            keyStore.load(input, password)
        }
        return keyStore
    }

    private fun secureProtocols(supportedProtocols: Array<String>): Array<String> {
        val enabled = ALLOWED_TLS_PROTOCOLS.filter { it in supportedProtocols }
        check(enabled.isNotEmpty()) { "This JVM does not support TLS 1.2 or TLS 1.3" }
        return enabled.toTypedArray()
    }

    private fun closeAfterFailure(socket: Closeable, originalException: Exception) {
        try {
            socket.close()
        } catch (closeException: IOException) {
            originalException.addSuppressed(closeException)
        }
    }

    companion object {
        const val KEYSTORE_PATH_ENV = "TELLO_KEYSTORE_PATH"
        const val KEYSTORE_PASSWORD_ENV = "TELLO_KEYSTORE_PASSWORD"
        const val KEY_PASSWORD_ENV = "TELLO_KEY_PASSWORD"
        const val TRUSTSTORE_PATH_ENV = "TELLO_TRUSTSTORE_PATH"
        const val TRUSTSTORE_PASSWORD_ENV = "TELLO_TRUSTSTORE_PASSWORD"

        private const val DEFAULT_KEYSTORE_PATH = "keystore/broker.jks"
        private const val KEYSTORE_TYPE = "JKS"
        private const val TLS_PROTOCOL = "TLS"
        private const val HOSTNAME_VERIFICATION = "HTTPS"
        private const val DEFAULT_BACKLOG = 50
        private const val MAX_PORT = 65535
        private val ALLOWED_TLS_PROTOCOLS = listOf("TLSv1.3", "TLSv1.2")

        private fun configuredKeyStorePath(): Path =
            Paths.get(System.getenv(KEYSTORE_PATH_ENV) ?: DEFAULT_KEYSTORE_PATH)

        private fun configuredTrustStorePath(): Path? =
            System.getenv(TRUSTSTORE_PATH_ENV)?.takeIf { it.isNotBlank() }?.let { Paths.get(it) }

        private fun requiredEnvironmentPassword(name: String): CharArray =
            System.getenv(name)?.toCharArray()
                ?: throw IllegalStateException("Set $name in the process environment before starting TLS")

        private fun optionalEnvironmentPassword(name: String): CharArray? =
            System.getenv(name)?.toCharArray()
    }
}
