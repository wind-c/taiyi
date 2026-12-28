package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.ExpiryPolicyConfig
import com.wind.taiyi.storage.CachedSession
import com.wind.taiyi.storage.ignite.IgniteSessionStorage
import io.vertx.core.buffer.Buffer
import io.vertx.mqtt.MqttWill
import io.netty.handler.codec.mqtt.MqttProperties
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*

class IgniteSessionStorageTest : AbstractIgniteTest()  {
  private lateinit var storage: IgniteSessionStorage

  private val sessionsCache = CacheConfig(
    name = "SESSIONS",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "TRANSACTIONAL",
    writeSynchronizationMode = "PRIMARY_SYNC",
    statisticsEnabled = true,
    indexedTypes = emptyList(),
    expiryPolicy = ExpiryPolicyConfig(
      type = "ACCESSED",
      duration = 86400000L
    ),
    evictionPolicy = null
  )

  override fun getTestSuffix() = "sessions"

  override fun afterStart() {
    storage = IgniteSessionStorage(ignite, sessionsCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `test saveSession and getSession`() {
    val clientId = "test-client-1"
    val session = createTestSession()

    storage.saveSession(clientId, session)
    val retrieved = storage.getSession(clientId)

    assertNotNull(retrieved)
    assertEquals(session.createdAt, retrieved!!.createdAt)
    assertEquals(session.lastAccessTime, retrieved.lastAccessTime)
    assertEquals(session.expiryInterval, retrieved.expiryInterval)
    assertEquals(session.topicAlias, retrieved.topicAlias)
    assertEquals(session.subscriptionIds, retrieved.subscriptionIds)
  }

  @Test
  fun `test removeSession`() {
    val clientId = "test-client-remove"
    val session = createTestSession()

    storage.saveSession(clientId, session)
    assertTrue(storage.existsSession(clientId))

    val removed = storage.removeSession(clientId)
    assertTrue(removed)
    assertFalse(storage.existsSession(clientId))
    assertNull(storage.getSession(clientId))
  }

  @Test
  fun `test removeSession non-existent`() {
    val clientId = "non-existent-client"

    val removed = storage.removeSession(clientId)
    assertFalse(removed)
  }

  @Test
  fun `test existsSession`() {
    val clientId = "test-client-exists"
    val session = createTestSession()

    assertFalse(storage.existsSession(clientId))

    storage.saveSession(clientId, session)
    assertTrue(storage.existsSession(clientId))

    storage.removeSession(clientId)
    assertFalse(storage.existsSession(clientId))
  }

  @Test
  fun `test getAllSessions`() {
    val sessions = mapOf(
      "client1" to createTestSession(),
      "client2" to createTestSession(),
      "client3" to createTestSession()
    )

    sessions.forEach { (clientId, session) ->
      storage.saveSession(clientId, session)
    }

    val allSessions = storage.getAllSessions()
    assertEquals(3, allSessions.size)
    assertTrue(allSessions.containsKey("client1"))
    assertTrue(allSessions.containsKey("client2"))
    assertTrue(allSessions.containsKey("client3"))
  }

  @Test
  fun `test getAllSessions empty`() {
    val allSessions = storage.getAllSessions()
    assertTrue(allSessions.isEmpty())
  }

  @Test
  fun `test session persistence after restart`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val clientId = "persistent-client"
        val session = createTestSession()

        // Save session before restart
        storage.saveSession(clientId, session)
      },
      verificationBlock = {
        val clientId = "persistent-client"
        assertTrue(storage.existsSession(clientId))
      }
    )
  }

  @Test
  fun `test multiple sessions persistence`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val sessions = mapOf(
          "client1" to createTestSession(),
          "client2" to createTestSession(),
          "client3" to createTestSession()
        )

        sessions.forEach { (clientId, session) ->
          storage.saveSession(clientId, session)
        }
      },
      verificationBlock = {
        val allSessions = storage.getAllSessions()
        assertEquals(3, allSessions.size)
        assertTrue(allSessions.containsKey("client1"))
        assertTrue(allSessions.containsKey("client2"))
        assertTrue(allSessions.containsKey("client3"))
      }
    )
  }

  private fun createTestSession(): CachedSession {
    val session = CachedSession(
      createdAt = System.currentTimeMillis(),
      lastAccessTime = System.currentTimeMillis(),
      expiryInterval = 3600
    )

    // Add some topic aliases and subscription IDs
    session.topicAlias[1] = "test/topic/1"
    session.topicAlias[2] = "test/topic/2"
    session.subscriptionIds["test/filter/+"] = 1
    session.subscriptionIds["test/filter/#"] = 2

    return session
  }

  private fun createTestWillMessage(): MqttWill {
    val willMessage = Buffer.buffer("Test will message")
    val willProperties = MqttProperties()

    return MqttWill(
      true,
      "test/will/topic",
      willMessage,
      1,
      false,
      willProperties
    )
  }

}
