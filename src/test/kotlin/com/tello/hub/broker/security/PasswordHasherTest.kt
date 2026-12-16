package com.tello.hub.broker.security

import com.tello.hub.broker.tcp.CredentialStore
import java.nio.file.Paths
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class PasswordHasherTest {
    @Test
    fun `hash verifies only the original password`() {
        val hasher = PasswordHasher()
        val hash = hasher.hashPassword("tello123".toCharArray())

        assertTrue(hasher.verifyPassword("tello123".toCharArray(), hash.saltHex, hash.hashHex))
        assertFalse(hasher.verifyPassword("different".toCharArray(), hash.saltHex, hash.hashHex))
    }

    @Test
    fun `development accounts authenticate with their documented password`() {
        val credentials = CredentialStore.load(Paths.get("config", "users.db"))
        val hasher = PasswordHasher()

        assertTrue(listOf("pilot1", "pilot2", "pilot3").all { username ->
            val credential = credentials.getValue(username)
            hasher.verifyPassword("tello123".toCharArray(), credential.saltHex, credential.hashHex)
        })
    }
}
