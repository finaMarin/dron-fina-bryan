package com.tello.hub.broker.security

import java.nio.ByteBuffer
import java.nio.CharBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.security.SecureRandom

data class PasswordHash(
    val saltHex: String,
    val hashHex: String
)

class PasswordHasher(
    private val secureRandom: SecureRandom = SecureRandom()
) {
    fun hashPassword(password: CharArray): PasswordHash {
        require(password.isNotEmpty()) { "Password must not be empty" }

        val salt = ByteArray(SALT_BYTES)
        secureRandom.nextBytes(salt)
        val saltHex = toHex(salt)
        val hash = try {
            try {
                calculateHash(password, salt)
            } catch (exception: CharacterCodingException) {
                throw IllegalArgumentException("Password contains invalid UTF-16", exception)
            }
        } finally {
            salt.fill(0)
        }

        return try {
            PasswordHash(saltHex, toHex(hash))
        } finally {
            hash.fill(0)
        }
    }

    fun verifyPassword(
        password: CharArray,
        saltHex: String,
        expectedHashHex: String
    ): Boolean {
        if (password.isEmpty()) return false

        val salt = decodeHex(saltHex, SALT_BYTES) ?: return false
        val expectedHash = decodeHex(expectedHashHex, HASH_BYTES)
        if (expectedHash == null) {
            salt.fill(0)
            return false
        }

        try {
            val actualHash = try {
                calculateHash(password, salt)
            } catch (_: CharacterCodingException) {
                return false
            }
            return try {
                MessageDigest.isEqual(actualHash, expectedHash)
            } finally {
                actualHash.fill(0)
            }
        } finally {
            salt.fill(0)
            expectedHash.fill(0)
        }
    }

    private fun calculateHash(password: CharArray, salt: ByteArray): ByteArray {
        val passwordBytes = encodePassword(password)
        val saltedPassword = ByteArray(salt.size + passwordBytes.size)
        try {
            System.arraycopy(salt, 0, saltedPassword, 0, salt.size)
            System.arraycopy(passwordBytes, 0, saltedPassword, salt.size, passwordBytes.size)
            return MessageDigest.getInstance(SHA_256).digest(saltedPassword)
        } finally {
            passwordBytes.fill(0)
            saltedPassword.fill(0)
        }
    }

    private fun encodePassword(password: CharArray): ByteArray {
        val encoded: ByteBuffer = StandardCharsets.UTF_8.newEncoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT)
            .encode(CharBuffer.wrap(password))
        return try {
            ByteArray(encoded.remaining()).also { encoded.get(it) }
        } finally {
            if (encoded.hasArray()) {
                encoded.array().fill(0)
            }
        }
    }

    private fun toHex(bytes: ByteArray): String = buildString(bytes.size * 2) {
        for (byte in bytes) {
            val value = byte.toInt() and 0xff
            append(HEX_DIGITS[value ushr 4])
            append(HEX_DIGITS[value and 0x0f])
        }
    }

    private fun decodeHex(value: String, expectedBytes: Int): ByteArray? {
        if (value.length != expectedBytes * 2) return null

        val result = ByteArray(expectedBytes)
        for (index in result.indices) {
            val high = hexValue(value[index * 2])
            val low = hexValue(value[index * 2 + 1])
            if (high < 0 || low < 0) {
                result.fill(0)
                return null
            }
            result[index] = ((high shl 4) or low).toByte()
        }
        return result
    }

    private fun hexValue(character: Char): Int = when (character) {
        in '0'..'9' -> character - '0'
        in 'a'..'f' -> character - 'a' + 10
        in 'A'..'F' -> character - 'A' + 10
        else -> -1
    }

    companion object {
        const val SALT_BYTES = 16
        const val HASH_BYTES = 32
        const val SHA_256 = "SHA-256"
        private const val HEX_DIGITS = "0123456789abcdef"
    }
}
