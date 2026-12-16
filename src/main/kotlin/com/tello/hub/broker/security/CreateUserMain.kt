package com.tello.hub.broker.security

import com.tello.hub.broker.tcp.CredentialStore
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Paths
import java.nio.file.StandardOpenOption

fun main(args: Array<String>) {
    require(args.size == 1) { "Usage: createUser <username>" }
    val username = args.single()
    require(USERNAME_PATTERN.matches(username)) {
        "Username must contain 1-64 letters, digits, dots, underscores or hyphens"
    }

    val credentialsFile = Paths.get(System.getenv("TELLO_USERS_FILE") ?: "config/users.db")
    val password = System.console()?.readPassword("Password for $username: ")
        ?: System.getenv("TELLO_NEW_USER_PASSWORD")?.toCharArray()
        ?: error("Run this task in a console or set TELLO_NEW_USER_PASSWORD in the process environment")

    try {
        require(password.isNotEmpty()) { "Password must not be empty" }
        val parent = credentialsFile.toAbsolutePath().parent
        if (parent != null) Files.createDirectories(parent)
        val credentials = if (Files.exists(credentialsFile)) {
            CredentialStore.load(credentialsFile)
        } else {
            emptyMap()
        }
        require(username !in credentials) { "User '$username' already exists" }

        val hash = PasswordHasher().hashPassword(password)
        Files.newBufferedWriter(
            credentialsFile,
            StandardCharsets.UTF_8,
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND
        ).use { writer ->
            writer.append("$username:${hash.saltHex}:${hash.hashHex}")
            writer.newLine()
        }
        println("Created user '$username' in $credentialsFile")
    } finally {
        password.fill('\u0000')
    }
}

private val USERNAME_PATTERN = Regex("[A-Za-z0-9._-]{1,64}")
