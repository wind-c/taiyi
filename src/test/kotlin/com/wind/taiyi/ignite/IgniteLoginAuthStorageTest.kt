package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.ignite.IgniteLoginAuthStorage
import org.apache.ignite.binary.BinaryObject
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import javax.cache.CacheException

class IgniteLoginAuthStorageTest : AbstractIgniteTest() {
  private lateinit var storage: IgniteLoginAuthStorage

  private val loginAuthCache = CacheConfig(
    name = "LOGIN_AUTH",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "ATOMIC",
    writeSynchronizationMode = "FULL_SYNC",
    statisticsEnabled = true,
    indexedTypes = emptyList(),
    expiryPolicy = null,
    evictionPolicy = null
  )

  override fun getTestSuffix() = "login-auth"

  override fun afterStart() {
    storage = IgniteLoginAuthStorage(ignite, loginAuthCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `test saveUser creates new user`() {
    val user = LoginAuthRecord(
      username = "testuser",
      password = "hashedpassword",
      isActive = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveUser(user)

    val retrieved = storage.getUser("testuser")
    assertNotNull(retrieved)
    assertEquals("testuser", retrieved!!.username)
    assertEquals("hashedpassword", retrieved.password)
    assertTrue(retrieved.isActive)
  }

  @Test
  fun `test getUser returns null for non-existent user`() {
    val result = storage.getUser("nonexistent")
    assertNull(result)
  }

  @Test
  fun `test getUser returns null for inactive user`() {
    val user = LoginAuthRecord(
      username = "inactiveuser",
      password = "password",
      isActive = false
    )

    storage.saveUser(user)

    val result = storage.getUser("inactiveuser")
    assertNull(result)
  }

  @Test
  fun `legacy binary records remain roleless on the existing six field query schema`() {
    val key = "taiyi-bootstrap-admin"
    val binary = ignite.binary().builder(LoginAuthRecord::class.java.name)
      .setField("username", "legacy-admin")
      .setField("password", "legacy-hash")
      .setField("isActive", true)
      .setField("createdAt", 100L)
      .setField("lastLoginAt", 42L)
      .setField("id", "stored-id-is-not-the-cache-key")
      .build()
    assertFalse(binary.hasField("roles"))
    storage.cache.withKeepBinary<String, BinaryObject>().put(key, binary)
    val configuredFields = storage.cache.getConfiguration(
      org.apache.ignite.configuration.CacheConfiguration<String, LoginAuthRecord>().javaClass).queryEntities.single().fields.keys
    assertEquals(setOf("id", "username", "password", "isActive", "createdAt", "lastLoginAt"), configuredFields)

    val byUsername = requireNotNull(storage.getUser("legacy-admin"))
    val byId = requireNotNull(storage.getUserById(key))

    assertNull(byUsername.roles, "Old records must never acquire an implicit admin role")
    assertEquals(key, byUsername.id)
    assertEquals(byUsername, byId)
    assertEquals(listOf(byUsername), storage.getAllUsers())
    assertEquals("legacy-hash", byUsername.password)
    assertEquals(100L, byUsername.createdAt)
    assertEquals(42L, byUsername.lastLoginAt)
  }

  @Test
  fun `lookup by id uses the cache identity and excludes missing or inactive users`() {
    storage.cache.put("real-key", LoginAuthRecord("operator", "hash", id = "untrusted-value-id", roles = setOf("admin")))
    storage.saveUser(LoginAuthRecord("inactive", "hash", isActive = false, id = "inactive-key", roles = setOf("admin")))

    assertEquals("real-key", storage.getUserById("real-key")?.id)
    assertEquals(setOf("admin"), storage.getUserById("real-key")?.roles)
    assertNull(storage.getUserById("missing"))
    assertNull(storage.getUserById("inactive-key"))
  }

  @Test
  fun `duplicate active usernames fail closed without hiding either identity from direct lookup`() {
    storage.saveUser(LoginAuthRecord("duplicate", "client-hash", id = "client-id", roles = setOf("client")))
    storage.saveUser(LoginAuthRecord("duplicate", "admin-hash", id = "admin-id", roles = setOf("admin")))

    assertThrows(CacheException::class.java) { storage.getUser("duplicate") }
    assertEquals(setOf("client"), storage.getUserById("client-id")?.roles)
    assertEquals(setOf("admin"), storage.getUserById("admin-id")?.roles)
  }

  @Test
  fun `password login metadata and deactivation mutations preserve stored roles`() {
    val roles = setOf("admin", "client")
    storage.saveUser(LoginAuthRecord("operator", "legacy-hash", createdAt = 100, id = "operator-id", roles = roles))
    val authenticated = requireNotNull(storage.getUser("operator"))
    storage.updateLastLogin("operator")
    assertTrue(storage.replacePasswordIfUnchanged(authenticated, "upgraded-hash"))
    assertEquals(roles, storage.getUser("operator")?.roles)
    storage.updatePassword("operator", "reset-hash")
    assertEquals(roles, storage.getUserById("operator-id")?.roles)

    storage.deactivateUser("operator")

    val inactive = storage.getAllUsers().single()
    assertEquals(roles, inactive.roles)
    assertEquals("reset-hash", inactive.password)
    assertEquals(100L, inactive.createdAt)
    assertNotNull(inactive.lastLoginAt)
    assertFalse(inactive.isActive)
  }

  @Test
  fun `updating roles preserves password and login metadata changed after its initial read`() {
    storage.saveUser(LoginAuthRecord("operator", "old-hash", createdAt = 100, id = "operator-id", roles = setOf("client")))
    val expected = requireNotNull(storage.getUser("operator"))
    storage.updatePassword("operator", "reset-hash")
    storage.updateLastLogin("operator")
    val current = requireNotNull(storage.getUser("operator"))

    assertTrue(storage.updateRoles(expected, setOf("admin")))

    assertEquals(current.copy(roles = setOf("admin")), storage.getUserById("operator-id"))
  }

  @ParameterizedTest
  @ValueSource(strings = ["missing-key", "wrong-username", "inactive", "inactive-snapshot", "missing-id"])
  fun `role changes require the same active record identity`(mismatch: String) {
    storage.saveUser(LoginAuthRecord("operator", "hash", createdAt = 100, id = "operator-id", roles = setOf("client")))
    val original = requireNotNull(storage.getUser("operator"))
    if (mismatch == "inactive") storage.deactivateUser("operator")
    val expected = when (mismatch) {
      "missing-key" -> original.copy(id = "missing-id")
      "wrong-username" -> original.copy(username = "another-user")
      "inactive-snapshot" -> original.copy(isActive = false)
      "missing-id" -> original.copy(id = null)
      else -> original
    }
    val winner = storage.getAllUsers().single()

    assertFalse(storage.updateRoles(expected, setOf("admin")))

    assertEquals(winner, storage.getAllUsers().single())
  }

  @Test
  fun `test updateLastLogin updates timestamp`() {
    val user = LoginAuthRecord(
      username = "loginuser",
      password = "password",
      isActive = true
    )

    storage.saveUser(user)

    val beforeUpdate = System.currentTimeMillis()
    storage.updateLastLogin("loginuser")

    val updated = storage.getUser("loginuser")
    assertNotNull(updated)
    assertNotNull(updated!!.lastLoginAt)
    assertTrue(updated.lastLoginAt!! >= beforeUpdate)
  }

  @Test
  fun `test updatePassword changes user password`() {
    val user = LoginAuthRecord(
      username = "pwduser",
      password = "oldpassword",
      isActive = true
    )

    storage.saveUser(user)
    storage.updatePassword("pwduser", "newpassword")

    val updated = storage.getUser("pwduser")
    assertNotNull(updated)
    assertEquals("newpassword", updated!!.password)
  }

  @Test
  fun `conditional password replacement preserves metadata changed after the authentication read`() {
    storage.saveUser(LoginAuthRecord("operator", "legacy-hash", createdAt = 100, id = "operator-id"))
    val authenticated = requireNotNull(storage.getUser("operator"))
    storage.updateLastLogin("operator")
    val current = requireNotNull(storage.getUser("operator"))

    val replaced = storage.replacePasswordIfUnchanged(authenticated, "upgraded-hash")

    assertTrue(replaced)
    assertNotNull(current.lastLoginAt)
    assertEquals(current.copy(password = "upgraded-hash"), storage.getUser("operator"))
  }

  @ParameterizedTest
  @ValueSource(strings = ["reset", "deactivate"])
  fun `conditional password replacement does not overwrite a later reset or deactivation`(change: String) {
    storage.saveUser(LoginAuthRecord("operator", "legacy-hash", createdAt = 100, id = "operator-id"))
    val authenticated = requireNotNull(storage.getUser("operator"))
    if (change == "reset") storage.updatePassword("operator", "reset-hash")
    else storage.deactivateUser("operator")
    val winner = storage.getAllUsers().single()

    val replaced = storage.replacePasswordIfUnchanged(authenticated, "upgraded-hash")

    assertFalse(replaced)
    assertEquals(winner, storage.getAllUsers().single())
  }

  @ParameterizedTest
  @ValueSource(strings = ["missing-key", "wrong-username", "wrong-hash", "inactive-snapshot", "missing-id"])
  fun `conditional password replacement requires the authenticated record identity and hash`(mismatch: String) {
    storage.saveUser(LoginAuthRecord("operator", "legacy-hash", createdAt = 100, id = "operator-id"))
    val authenticated = requireNotNull(storage.getUser("operator"))
    val expected = when (mismatch) {
      "missing-key" -> authenticated.copy(id = "missing-id")
      "wrong-username" -> authenticated.copy(username = "another-user")
      "wrong-hash" -> authenticated.copy(password = "another-hash")
      "inactive-snapshot" -> authenticated.copy(isActive = false)
      else -> authenticated.copy(id = null)
    }

    val replaced = storage.replacePasswordIfUnchanged(expected, "upgraded-hash")

    assertFalse(replaced)
    assertEquals(listOf(authenticated), storage.getAllUsers())
  }

  @Test
  fun `test deactivateUser sets user inactive`() {
    val user = LoginAuthRecord(
      username = "activeuser",
      password = "password",
      isActive = true
    )

    storage.saveUser(user)
    storage.deactivateUser("activeuser")

    // Should return null since user is now inactive
    val result = storage.getUser("activeuser")
    assertNull(result)
  }

  @Test
  fun `test persistence after restart`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val user = LoginAuthRecord(
          username = "persistuser",
          password = "password",
          isActive = true
        )

        storage.saveUser(user)
      },
      verificationBlock = {
        val retrieved = storage.getUser("persistuser")
        assertNotNull(retrieved)
        assertEquals("persistuser", retrieved!!.username)
      }
    )
  }

  @Test
  fun `test updateLastLogin persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val user = LoginAuthRecord(
          username = "loginpersist",
          password = "password",
          isActive = true
        )

        storage.saveUser(user)
        storage.updateLastLogin("loginpersist")
      },
      verificationBlock = {
        val updated = storage.getUser("loginpersist")
        assertNotNull(updated)
        assertNotNull(updated!!.lastLoginAt)
      }
    )
  }

  @Test
  fun `test updatePassword persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val user = LoginAuthRecord(
          username = "pwdpersist",
          password = "oldpassword",
          isActive = true
        )

        storage.saveUser(user)
        storage.updatePassword("pwdpersist", "newpassword")
      },
      verificationBlock = {
        val updated = storage.getUser("pwdpersist")
        assertNotNull(updated)
        assertEquals("newpassword", updated!!.password)
      }
    )
  }

  @Test
  fun `test deactivateUser persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val user = LoginAuthRecord(
          username = "deactivatepersist",
          password = "password",
          isActive = true
        )

        storage.saveUser(user)
        storage.deactivateUser("deactivatepersist")
      },
      verificationBlock = {
        val result = storage.getUser("deactivatepersist")
        assertNull(result)
      }
    )
  }

  @Test
  fun `test getAllUsers returns all users`() {
    val users = listOf(
      LoginAuthRecord(
        username = "user-all-1",
        password = "password1",
        isActive = true
      ),
      LoginAuthRecord(
        username = "user-all-2",
        password = "password2",
        isActive = true
      ),
      LoginAuthRecord(
        username = "user-all-3",
        password = "password3",
        isActive = false
      )
    )

    users.forEach { storage.saveUser(it) }

    val allUsers = storage.getAllUsers()
    assertEquals(3, allUsers.size)

    val user1 = allUsers.find { it.username == "user-all-1" }
    assertNotNull(user1)
    assertEquals("password1", user1!!.password)
    assertTrue(user1.isActive)

    val user2 = allUsers.find { it.username == "user-all-2" }
    assertNotNull(user2)
    assertEquals("password2", user2!!.password)
    assertTrue(user2.isActive)

    val user3 = allUsers.find { it.username == "user-all-3" }
    assertNotNull(user3)
    assertEquals("password3", user3!!.password)
    assertFalse(user3.isActive)
  }

  @Test
  fun `test getAllUsers returns empty list when no users`() {
    val allUsers = storage.getAllUsers()
    assertTrue(allUsers.isEmpty())
  }
}
