package com.wind.taiyi.auth

import com.wind.taiyi.utils.BlockingTaskRejectedException
import io.mockk.every
import io.mockk.just
import io.mockk.mockkConstructor
import io.mockk.Runs
import io.mockk.unmockkConstructor
import org.bouncycastle.crypto.generators.Argon2BytesGenerator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class PasswordHasherTest {
    @Test
    fun `verify accepts independently generated Argon2id vector`() {
        assertTrue(PasswordHasher.verify("password", PASSWORD_VECTOR))
        assertFalse(PasswordHasher.verify("wrong-password", PASSWORD_VECTOR))
    }

    @Test
    fun `verify uses UTF-8 and preserves leading and trailing password spaces`() {
        assertTrue(PasswordHasher.verify(" 密码pässword ", UNICODE_VECTOR))
        assertFalse(PasswordHasher.verify("密码pässword", UNICODE_VECTOR))
    }

    @Test
    fun `hash uses the supported profile with independent random salts`() {
        val first = PasswordHasher.hash("same-password")
        val second = PasswordHasher.hash("same-password")

        val format = Regex("\\\$argon2id\\\$v=19\\\$m=19456,t=2,p=1\\\$[A-Za-z0-9+/]{22}\\\$[A-Za-z0-9+/]{43}")
        assertTrue(format.matches(first))
        assertTrue(format.matches(second))
        assertNotEquals(first.split('$')[4], second.split('$')[4])
        assertNotEquals(first, second)
        assertTrue(PasswordHasher.verify("same-password", first))
        assertTrue(PasswordHasher.verify("same-password", second))
        assertFalse(PasswordHasher.verify("different-password", first))
    }

    @Test
    fun `verify accepts only lowercase legacy SHA-256 and checks the password`() {
        val legacy = "5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8"

        assertTrue(PasswordHasher.isLegacy(legacy))
        assertTrue(PasswordHasher.verify("password", legacy))
        assertFalse(PasswordHasher.verify("wrong-password", legacy))
        listOf(legacy.uppercase(), " $legacy", legacy.dropLast(1), "g".repeat(64)).forEach {
            assertFalse(PasswordHasher.isLegacy(it), it)
            assertFalse(PasswordHasher.verify("password", it), it)
        }
    }

    @Test
    fun `verify rejects unsupported profiles and malformed or noncanonical PHC strings`() {
        val invalid = listOf(
            "",
            "x".repeat(10_000),
            PASSWORD_VECTOR.replace("argon2id", "argon2i"),
            PASSWORD_VECTOR.replace("v=19", "v=16"),
            PASSWORD_VECTOR.replace("m=19456", "m=19457"),
            PASSWORD_VECTOR.replace("t=2", "t=3"),
            PASSWORD_VECTOR.replace("p=1", "p=2"),
            PASSWORD_VECTOR.replace("m=19456,t=2,p=1", "t=2,m=19456,p=1"),
            PASSWORD_VECTOR.replace(SALT, "$SALT=="),
            PASSWORD_VECTOR.replace(SALT, SALT.dropLast(1)),
            PASSWORD_VECTOR.replace(SALT, SALT.dropLast(1) + "?"),
            PASSWORD_VECTOR.replace(SALT, SALT.dropLast(1) + "x"),
            PASSWORD_VECTOR + "=",
            PASSWORD_VECTOR.dropLast(1),
            PASSWORD_VECTOR.dropLast(1) + "?",
            PASSWORD_VECTOR.dropLast(1) + "1",
            PASSWORD_VECTOR + "$"
        )

        invalid.forEach { assertFalse(PasswordHasher.verify("password", it), it) }
    }

    @Test
    fun `KDF permits follow physical completion even after caller cancellation`() {
        val entered = CountDownLatch(2)
        val release = CountDownLatch(1)
        val finished = CountDownLatch(2)
        val executor = Executors.newFixedThreadPool(2)
        mockkConstructor(Argon2BytesGenerator::class)
        try {
            every { anyConstructed<Argon2BytesGenerator>().init(any()) } just Runs
            every {
                anyConstructed<Argon2BytesGenerator>().generateBytes(any<ByteArray>(), any<ByteArray>())
            } answers {
                entered.countDown()
                check(release.await(5, TimeUnit.SECONDS)) { "Timed out waiting to release the KDF" }
                secondArg<ByteArray>().also { it.fill(7) }.size
            }
            val tasks = (1..2).map {
                executor.submit<String> {
                    try {
                        PasswordHasher.hash("password")
                    } finally {
                        finished.countDown()
                    }
                }
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS), "Both physical KDF operations must be running")

            assertThrows(BlockingTaskRejectedException::class.java) { PasswordHasher.hash("third") }
            assertTrue(tasks.first().cancel(false))
            assertThrows(BlockingTaskRejectedException::class.java) { PasswordHasher.hash("third") }
            assertEquals(2L, finished.count, "Cancelling the caller must not complete the physical operation")

            release.countDown()
            assertTrue(finished.await(5, TimeUnit.SECONDS))
            tasks.last().get(5, TimeUnit.SECONDS)
            executor.shutdown()
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
            assertTrue(PasswordHasher.hash("recovered").startsWith(PREFIX))
        } finally {
            release.countDown()
            executor.shutdownNow()
            try {
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "KDF test workers must stop")
            } finally {
                unmockkConstructor(Argon2BytesGenerator::class)
            }
        }
    }

    companion object {
        private const val PREFIX = "\$argon2id\$v=19\$m=19456,t=2,p=1\$"
        private const val SALT = "AAECAwQFBgcICQoLDA0ODw"
        // OpenSSL 3.5.5: kdf -keylen 32 -kdfopt hexsalt:000102030405060708090a0b0c0d0e0f
        // -kdfopt version:19 -kdfopt memcost:19456 -kdfopt iter:2 -kdfopt lanes:1 -kdfopt threads:1 ARGON2ID
        // hexpass is 70617373776f7264 and 20e5af86e7a08170c3a47373776f726420 respectively.
        private const val PASSWORD_VECTOR = PREFIX + SALT + "\$OZA6NM05OHZDbmcc1pDf6Kuc57E0WafgTsDk8GlN2w0"
        private const val UNICODE_VECTOR = PREFIX + SALT + "\$faIchKvEZ6ZAxcX0H4ApXieYCsrHGJ/ptCCk7Gs/GqE"
    }
}
