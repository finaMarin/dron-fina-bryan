package com.tello.hub.broker.process

import java.io.BufferedReader
import java.io.IOException
import java.io.InputStream
import java.io.InputStreamReader
import java.nio.charset.StandardCharsets
import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.TimeUnit
import java.util.logging.Level
import java.util.logging.Logger

class SimulatorManager(
    private val executable: Path = defaultJavaExecutable(),
    private val arguments: List<String> = defaultSimulatorArguments(),
    private val workingDirectory: Path? = null,
    private val logger: Logger = Logger.getLogger(SimulatorManager::class.java.name)
) : AutoCloseable {
    private var process: Process? = null

    private val shutdownHook = Thread(
        { stop() },
        "tello-simulator-shutdown"
    )

    init {
        Runtime.getRuntime().addShutdownHook(shutdownHook)
    }

    @Synchronized
    fun start(): Process {
        process?.takeIf { it.isAlive }?.let {
            logger.warning("Tello simulator is already running")
            return it
        }
        process = null

        val command = listOf(executable.toString()) + arguments
        val builder = ProcessBuilder(command)
        workingDirectory?.let { builder.directory(it.toFile()) }

        logger.info("Starting Tello simulator: ${command.joinToString(" ")}")
        val child = try {
            builder.start()
        } catch (exception: IOException) {
            logger.log(Level.SEVERE, "Could not start the Tello simulator", exception)
            throw IllegalStateException("Could not start the Tello simulator", exception)
        }

        process = child
        startOutputReader(child.inputStream, "stdout", Level.INFO)
        startOutputReader(child.errorStream, "stderr", Level.WARNING)
        startExitMonitor(child)
        return child
    }

    @Synchronized
    fun isRunning(): Boolean = process?.isAlive == true

    @Synchronized
    fun stop() {
        val child = process
        if (child == null) {
            logger.fine("Tello simulator is not running")
            return
        }

        if (!child.isAlive) {
            process = null
            logger.info("Tello simulator has already finished")
            return
        }

        logger.info("Stopping Tello simulator")
        requestGracefulShutdown(child)
        try {
            if (!child.waitFor(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                logger.warning("Tello simulator did not stop cleanly; requesting termination")
                child.destroy()
                if (!child.waitFor(TERMINATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    logger.warning("Tello simulator did not terminate; forcing termination")
                    child.destroyForcibly()
                    child.waitFor()
                }
            }
        } catch (exception: InterruptedException) {
            child.destroyForcibly()
            Thread.currentThread().interrupt()
            throw IllegalStateException("Interrupted while stopping the Tello simulator", exception)
        } finally {
            if (!child.isAlive) {
                process = null
            }
        }

        logger.info("Tello simulator stopped")
    }

    private fun requestGracefulShutdown(child: Process) {
        logger.info("Requesting graceful Tello simulator shutdown")
        try {
            child.outputStream.use { stream ->
                stream.write(SHUTDOWN_COMMAND.toByteArray(StandardCharsets.UTF_8))
                stream.flush()
            }
        } catch (exception: IOException) {
            logger.log(Level.WARNING, "Could not send graceful shutdown to the Tello simulator", exception)
        }
    }

    override fun close() {
        stop()
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook)
        } catch (_: IllegalStateException) {
            // The JVM is already shutting down and will run the hook.
        }
    }

    private fun startOutputReader(stream: InputStream, name: String, level: Level) {
        Thread(
            {
                try {
                    BufferedReader(InputStreamReader(stream, StandardCharsets.UTF_8)).use { reader ->
                        while (true) {
                            val line = reader.readLine() ?: break
                            logger.log(level, "[simulator $name] $line")
                        }
                    }
                } catch (exception: IOException) {
                    logger.log(Level.FINE, "Finished reading simulator $name", exception)
                }
            },
            "tello-simulator-$name"
        ).apply {
            isDaemon = true
            start()
        }
    }

    private fun startExitMonitor(child: Process) {
        Thread(
            {
                try {
                    val exitCode = child.waitFor()
                    logger.info("Tello simulator exited with code $exitCode")
                } catch (exception: InterruptedException) {
                    Thread.currentThread().interrupt()
                    logger.log(Level.WARNING, "Interrupted while monitoring the Tello simulator", exception)
                } finally {
                    synchronized(this) {
                        if (process === child) {
                            process = null
                        }
                    }
                }
            },
            "tello-simulator-exit-monitor"
        ).apply {
            isDaemon = true
            start()
        }
    }

    companion object {
        private const val STOP_TIMEOUT_SECONDS = 2L
        private const val TERMINATE_TIMEOUT_SECONDS = 1L
        private const val SHUTDOWN_COMMAND = "shutdown\n"
        private const val SIMULATOR_MAIN_CLASS = "com.tello.hub.simulator.TelloSimulator"

        private fun defaultJavaExecutable(): Path {
            val executableName = if (System.getProperty("os.name").startsWith("Windows", true)) {
                "java.exe"
            } else {
                "java"
            }
            return Paths.get(System.getProperty("java.home"), "bin", executableName)
        }

        private fun defaultSimulatorArguments(): List<String> = listOf(
            "-cp",
            System.getProperty("java.class.path"),
            SIMULATOR_MAIN_CLASS
        )
    }
}
