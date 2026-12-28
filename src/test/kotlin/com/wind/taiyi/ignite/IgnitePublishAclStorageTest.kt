package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.PublishAclRule
import com.wind.taiyi.storage.ignite.IgnitePublishAclStorage
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class IgnitePublishAclStorageTest : AbstractIgniteTest() {
  private lateinit var storage: IgnitePublishAclStorage

  private val publishAclCache = CacheConfig(
    name = "PUBLISH_ACL",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "ATOMIC",
    writeSynchronizationMode = "PRIMARY_SYNC",
    statisticsEnabled = true,
    indexedTypes = emptyList(),
    expiryPolicy = null,
    evictionPolicy = null
  )

  override fun getTestSuffix(): String = "pub-acl"

  override fun afterStart() {
    storage = IgnitePublishAclStorage(ignite, publishAclCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `test saveAclRule`() {
    val rule = PublishAclRule(
      id = "test-id-1",
      clientId = "client1",
      topicPattern = "topic/test",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)

    val retrieved = storage.getAclRule("client1", "topic/test")
    assertNotNull(retrieved)
    assertEquals(rule.clientId, retrieved!!.clientId)
    assertEquals(rule.topicPattern, retrieved.topicPattern)
    assertEquals(rule.allowed, retrieved.allowed)
  }

  @Test
  fun `test saveAclRule with null id generates UUID`() {
    val rule = PublishAclRule(
      id = null,
      clientId = "client2",
      topicPattern = "topic/auto",
      allowed = false,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)

    val retrieved = storage.getAclRule("client2", "topic/auto")
    assertNotNull(retrieved)
    assertNotNull(retrieved!!.id)
    assertTrue(retrieved.id!!.startsWith("client2:"))
  }

  @Test
  fun `test getAclRule returns null for non-existent rule`() {
    val result = storage.getAclRule("nonexistent", "topic/none")
    assertNull(result)
  }

  @Test
  fun `test removeAclRule`() {
    val rule = PublishAclRule(
      id = "test-id-2",
      clientId = "client3",
      topicPattern = "topic/remove",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)
    assertTrue(storage.removeAclRule("client3", "topic/remove"))

    val retrieved = storage.getAclRule("client3", "topic/remove")
    assertNull(retrieved)
  }

  @Test
  fun `test updateAclRule`() {
    val rule = PublishAclRule(
      id = "test-id-3",
      clientId = "client4",
      topicPattern = "topic/update",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)
    assertTrue(storage.updateAclRule("client4", "topic/update", false))

    val updated = storage.getAclRule("client4", "topic/update")
    assertNotNull(updated)
    assertFalse(updated!!.allowed)
  }

  @Test
  fun `test updateAclRuleById`() {
    val rule = PublishAclRule(
      id = "test-id-4",
      clientId = "client5",
      topicPattern = "topic/update-by-id",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)
    assertTrue(storage.updateAclRuleById("test-id-4", false))

    val updated = storage.getAclRule("client5", "topic/update-by-id")
    assertNotNull(updated)
    assertFalse(updated!!.allowed)
  }

  @Test
  fun `test getClientAclRules`() {
    val rules = listOf(
      PublishAclRule("client6", "topic/1", true, System.currentTimeMillis(), "id1",),
      PublishAclRule("client6", "topic/2", false, System.currentTimeMillis(), "id2"),
      PublishAclRule("client7", "topic/3", true, System.currentTimeMillis(), "id3")
    )

    rules.forEach { storage.saveAclRule(it) }

    val clientRules = storage.getClientAclRules("client6")
    assertEquals(2, clientRules.size)
    assertTrue(clientRules.containsKey("topic/1"))
    assertTrue(clientRules.containsKey("topic/2"))
    assertFalse(clientRules.containsKey("topic/3"))
  }

  @Test
  fun `test persistence after restart`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val rule = PublishAclRule(
          id = "persist-test",
          clientId = "persist-client",
          topicPattern = "topic/persist",
          allowed = true,
          createdAt = System.currentTimeMillis()
        )

        storage.saveAclRule(rule)
      },
      verificationBlock = {
        val retrieved = storage.getAclRule("persist-client", "topic/persist")
        assertNotNull(retrieved)
        assertEquals("persist-test", retrieved!!.id)
        assertEquals("persist-client", retrieved.clientId)
        assertEquals("topic/persist", retrieved.topicPattern)
        assertTrue(retrieved.allowed)
      }
    )
  }

  @Test
  fun `test getAllAclRules returns all rules`() {
    val rules = listOf(
      PublishAclRule("clientA", "topic/alpha", true, System.currentTimeMillis(), "id-alpha"),
      PublishAclRule("clientB", "topic/beta", false, System.currentTimeMillis(), "id-beta"),
      PublishAclRule("clientC", "topic/gamma", true, System.currentTimeMillis(), "id-gamma")
    )

    rules.forEach { storage.saveAclRule(it) }

    val allRules = storage.getAllAclRules()
    assertEquals(3, allRules.size)

    val ruleA = allRules.find { it.clientId == "clientA" }
    assertNotNull(ruleA)
    assertEquals("topic/alpha", ruleA!!.topicPattern)
    assertTrue(ruleA.allowed)

    val ruleB = allRules.find { it.clientId == "clientB" }
    assertNotNull(ruleB)
    assertEquals("topic/beta", ruleB!!.topicPattern)
    assertFalse(ruleB.allowed)

    val ruleC = allRules.find { it.clientId == "clientC" }
    assertNotNull(ruleC)
    assertEquals("topic/gamma", ruleC!!.topicPattern)
    assertTrue(ruleC.allowed)
  }

  @Test
  fun `test getAllAclRules returns empty list when no rules`() {
    val allRules = storage.getAllAclRules()
    assertTrue(allRules.isEmpty())
  }

  @Test
  fun `test update persistence after restart`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val rule = PublishAclRule(
          id = "update-persist-test",
          clientId = "update-client",
          topicPattern = "topic/update-persist",
          allowed = true,
          createdAt = System.currentTimeMillis()
        )

        storage.saveAclRule(rule)
        storage.updateAclRule("update-client", "topic/update-persist", false)
      },
      verificationBlock = {
        val updated = storage.getAclRule("update-client", "topic/update-persist")
        assertNotNull(updated)
        assertFalse(updated!!.allowed)
      }
    )
  }

  @Test
  fun `test remove persistence after restart`() {
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        val rule = PublishAclRule(
          id = "remove-persist-test",
          clientId = "remove-client",
          topicPattern = "topic/remove-persist",
          allowed = true,
          createdAt = System.currentTimeMillis()
        )

        storage.saveAclRule(rule)
        storage.removeAclRule("remove-client", "topic/remove-persist")
      },
      verificationBlock = {
        val removed = storage.getAclRule("remove-client", "topic/remove-persist")
        assertNull(removed)
      }
    )
  }
}
