package com.wind.taiyi.ignite

import com.wind.taiyi.auth.LocalStorageAuth
import com.wind.taiyi.auth.UserRoles
import com.wind.taiyi.config.AuthProviderConfig
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class ConfiguredUserRolesTest : AbstractIgniteTest() {
    private lateinit var storage: IgniteLoginAuthStorage

    override fun getTestSuffix() = "configured-user-roles"

    override fun afterStart() {
        storage = IgniteLoginAuthStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", "LOGIN_AUTH")))
    }

    override fun beforeCleanup() {
        storage.cache.clear()
    }

    @Test
    fun `configured users skip invalid new credentials and continue with later valid entries`() = runBlocking {
        val existing = LoginAuthRecord("existing-seed", PASSWORD_VECTOR, isActive = false,
            id = "existing-seed-id", roles = emptySet())
        storage.saveUser(existing)
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns storage
        val manager = AuthDataManager(storageManager)
        val users = listOf(
            JsonObject().put("username", "invalid\u0001seed").put("password", "valid-password"),
            mapOf("username" to "u".repeat(129), "password" to "valid-password"),
            mapOf("username" to "short-password-seed", "password" to "1234567"),
            JsonObject().put("username", "long-password-seed").put("password", "p".repeat(1025)),
            mapOf("username" to existing.username, "password" to "short", "roles" to listOf(UserRoles.ADMIN)),
            JsonObject().put("username", " valid-seed ").put("password", " valid-password ")
        )
        val providers = listOf(AuthProviderConfig(type = "memory", config = mapOf("users" to users)))

        val created = manager.syncConfiguredUsers(providers)

        assertEquals(1, created, "Bad entries must not block a later valid configured user")
        assertEquals(setOf(existing.username, " valid-seed "), storage.getAllUsers().map { it.username }.toSet())
        assertEquals(existing, storage.cache.get(requireNotNull(existing.id)))
        val authentication = LocalStorageAuth(storageManager)
        assertEquals(" valid-seed ", authentication.authenticateUser(" valid-seed ", " valid-password ")?.username)
        assertNull(authentication.authenticateUser("valid-seed", "valid-password"))
        assertEquals(0, manager.syncConfiguredUsers(providers))
    }

    @Test
    fun `direct password updates reject invalid new passwords and preserve existing credentials`() = runBlocking {
        val original = LoginAuthRecord("historical-user", PASSWORD_VECTOR, id = "historical-user-id")
        storage.saveUser(original)
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns storage
        val manager = AuthDataManager(storageManager)

        val result = runCatching { manager.updateUserPassword(original.username, "1234567") }

        assertTrue(result.exceptionOrNull() is IllegalArgumentException,
            "Direct plaintext password writes must reject the same invalid credentials as HTTP")
        assertTrue(runCatching { manager.updateUserPassword(original, "1234567") }
            .exceptionOrNull() is IllegalArgumentException)
        assertEquals(original, storage.getUser(original.username))
    }

    @Test
    fun `direct user creation rejects invalid new usernames and passwords`() = runBlocking {
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns storage
        val manager = AuthDataManager(storageManager)
        val invalidCredentials = listOf(
            "" to "valid-password", "invalid\u0001user" to "valid-password",
            "u".repeat(129) to "valid-password", "new-user" to "1234567",
            "new-user" to "        ", "new-user" to "p".repeat(1025)
        )

        for ((username, password) in invalidCredentials) {
            val result = runCatching { manager.createUser(username, password) }
            assertTrue(result.exceptionOrNull() is IllegalArgumentException)
            assertTrue(storage.getAllUsers().isEmpty())
        }
    }

    @Test
    fun `configured admin roles reach authentication while repeated startup preserves revoked and inactive users`() = runBlocking {
        val revoked = LoginAuthRecord("revoked-seed", PASSWORD_VECTOR, createdAt = 100L,
            lastLoginAt = 200L, id = "revoked-seed-id", roles = setOf(UserRoles.CLIENT))
        val inactive = LoginAuthRecord("inactive-seed", PASSWORD_VECTOR, isActive = false,
            createdAt = 300L, lastLoginAt = 400L, id = "inactive-seed-id", roles = setOf(UserRoles.ADMIN))
        storage.saveUser(revoked)
        storage.saveUser(inactive)
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns storage
        val manager = AuthDataManager(storageManager)
        val authentication = LocalStorageAuth(storageManager)
        val providers = listOf(AuthProviderConfig("memory", mapOf("users" to listOf(
            JsonObject().put("username", "recovery-admin").put("password", "configured-password")
                .put("roles", JsonArray(listOf(UserRoles.ADMIN))),
            mapOf("username" to "configured-client", "password" to "client-password"),
            mapOf("username" to revoked.username, "password" to "replacement-password",
                "roles" to listOf(UserRoles.ADMIN)),
            JsonObject().put("username", inactive.username).put("password", "replacement-password")
                .put("roles", JsonArray(listOf(UserRoles.ADMIN)))
        ))))

        val created = manager.syncConfiguredUsers(providers)

        val admin = requireNotNull(storage.getUser("recovery-admin"))
        assertEquals(setOf(UserRoles.ADMIN), admin.roles,
            "An explicitly configured recovery administrator must retain its configured roles")
        assertEquals(2, created, "Only previously absent usernames may be seeded")
        assertTrue(admin.password.startsWith("\$argon2id\$"))
        assertEquals(admin, authentication.authenticateUser("recovery-admin", "configured-password"))
        val client = requireNotNull(authentication.authenticateUser("configured-client", "client-password"))
        assertEquals(setOf(UserRoles.CLIENT), client.roles)
        assertEquals(revoked, authentication.authenticateUser(revoked.username, "password"))
        assertNull(authentication.authenticateUser(inactive.username, "password"))
        assertNull(authentication.authenticateUser(revoked.username, "replacement-password"))
        assertEquals(revoked, storage.cache.get(requireNotNull(revoked.id)))
        assertEquals(inactive, storage.cache.get(requireNotNull(inactive.id)))
        assertEquals(4, storage.getAllUsers().size)

        assertTrue(storage.updateRoles(admin, setOf(UserRoles.CLIENT)))
        val beforeRestart = storage.getAllUsers().associateBy { it.id }

        val restartedManager = AuthDataManager(storageManager)
        val createdAfterRestart = restartedManager.syncConfiguredUsers(providers)

        assertEquals(0, createdAfterRestart)
        assertEquals(beforeRestart, storage.getAllUsers().associateBy { it.id },
            "Repeated startup must preserve passwords, metadata, revocations and inactive records")
        val restartedAuthentication = LocalStorageAuth(storageManager)
        assertEquals(admin.copy(roles = setOf(UserRoles.CLIENT)),
            restartedAuthentication.authenticateUser("recovery-admin", "configured-password"))
        assertEquals(revoked, restartedAuthentication.authenticateUser(revoked.username, "password"))
        assertNull(restartedAuthentication.authenticateUser(inactive.username, "password"))
    }

    private companion object {
        // Independent OpenSSL Argon2id vector for plaintext "password" and salt 000102...0f.
        const val PASSWORD_VECTOR = "\$argon2id\$v=19\$m=19456,t=2,p=1\$AAECAwQFBgcICQoLDA0ODw\$OZA6NM05OHZDbmcc1pDf6Kuc57E0WafgTsDk8GlN2w0"
    }
}
