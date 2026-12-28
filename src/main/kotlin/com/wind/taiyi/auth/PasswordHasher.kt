package com.wind.taiyi.auth

import com.wind.taiyi.utils.BlockingTaskRejectedException
import org.bouncycastle.crypto.generators.Argon2BytesGenerator
import org.bouncycastle.crypto.params.Argon2Parameters
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import java.util.HexFormat
import java.util.concurrent.Semaphore

/** Blocking password operations; callers must use the owned storage worker boundary. */
object PasswordHasher {
    private const val MEMORY_KIB = 19 * 1024
    private const val ITERATIONS = 2
    private const val PARALLELISM = 1
    private const val VERSION = Argon2Parameters.ARGON2_VERSION_13
    private const val SALT_BYTES = 16
    private const val HASH_BYTES = 32
    private const val PREFIX = "\$argon2id\$v=$VERSION\$m=$MEMORY_KIB,t=$ITERATIONS,p=$PARALLELISM\$"
    private val random = SecureRandom()
    // No waiting queue or retained Vert.x owner; permits follow physical KDF completion.
    private val capacity = Semaphore(2)
    private val encoder = Base64.getEncoder().withoutPadding()
    private val decoder = Base64.getDecoder()
    private val legacyFormat = Regex("[0-9a-f]{64}")

    fun hash(password: String): String {
        val salt = ByteArray(SALT_BYTES).also { random.nextBytes(it) }
        try {
            val derived = derive(password, salt)
            return try {
                PREFIX + encoder.encodeToString(salt) + "$" + encoder.encodeToString(derived)
            } finally {
                derived.fill(0)
            }
        } finally {
            salt.fill(0)
        }
    }

    fun isLegacy(encoded: String): Boolean = legacyFormat.matches(encoded)

    fun verify(password: String, encoded: String): Boolean {
        if (isLegacy(encoded)) {
            val bytes = password.toByteArray(Charsets.UTF_8)
            val expected = HexFormat.of().parseHex(encoded)
            try {
                val actual = MessageDigest.getInstance("SHA-256").digest(bytes)
                return try { MessageDigest.isEqual(expected, actual) } finally { actual.fill(0) }
            } finally {
                bytes.fill(0)
                expected.fill(0)
            }
        }
        // Accept only the supported cost profile, before decoding or allocating Argon2 memory.
        if (encoded.length != PREFIX.length + 22 + 1 + 43 || !encoded.startsWith(PREFIX)) return false
        val fields = encoded.substring(PREFIX.length).split('$')
        if (fields.size != 2) return false
        val salt = decodeCanonical(fields[0], SALT_BYTES) ?: return false
        val expected = decodeCanonical(fields[1], HASH_BYTES) ?: run { salt.fill(0); return false }
        try {
            val actual = derive(password, salt)
            return try { MessageDigest.isEqual(expected, actual) } finally { actual.fill(0) }
        } finally {
            salt.fill(0)
            expected.fill(0)
        }
    }

    private fun decodeCanonical(value: String, size: Int): ByteArray? {
        val bytes = runCatching { decoder.decode(value) }.getOrNull() ?: return null
        if (bytes.size == size && encoder.encodeToString(bytes) == value) return bytes
        bytes.fill(0)
        return null
    }

    private fun derive(password: String, salt: ByteArray): ByteArray {
        if (!capacity.tryAcquire()) throw BlockingTaskRejectedException()
        try {
            val bytes = password.toByteArray(Charsets.UTF_8)
            val output = ByteArray(HASH_BYTES)
            val parameters = Argon2Parameters.Builder(Argon2Parameters.ARGON2_id)
                .withVersion(VERSION)
                .withMemoryAsKB(MEMORY_KIB).withIterations(ITERATIONS).withParallelism(PARALLELISM)
                .withSalt(salt).build()
            try {
                Argon2BytesGenerator().apply { init(parameters) }.generateBytes(bytes, output)
                return output
            } catch (failure: Throwable) {
                output.fill(0)
                throw failure
            } finally {
                bytes.fill(0)
                parameters.clear()
            }
        } finally {
            capacity.release()
        }
    }
}
