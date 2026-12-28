package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.SubscribeAclRule
import com.wind.taiyi.storage.ignite.IgniteSubscribeAclStorage
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/**
 * Test class for IgniteSubscribeAclStorage
 * Inherits common Ignite test setup from AbstractIgniteTest
 */
class IgniteSubscribeAclStorageTest : AbstractIgniteTest() {
  private lateinit var storage: IgniteSubscribeAclStorage

  private val subscribeAclCache = CacheConfig(
    name = "SUBSCRIBE_ACL",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "ATOMIC",
    writeSynchronizationMode = "PRIMARY_SYNC",
    statisticsEnabled = true,
    indexedTypes = emptyList(),
    expiryPolicy = null,
    evictionPolicy = null
  )

  override fun getTestSuffix() = "sub-acl"

  override fun afterStart() {
    storage = IgniteSubscribeAclStorage(ignite, subscribeAclCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `test saveAclRule`() {
    val rule = SubscribeAclRule(
      id = "test-rule-1",
      clientId = "client1",
      topicPattern = "topic/+",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)

    val retrieved = storage.getAclRule("client1", "topic/+")
    assertNotNull(retrieved)
    assertEquals(rule.clientId, retrieved!!.clientId)
    assertEquals(rule.topicPattern, retrieved.topicPattern)
    assertEquals(rule.allowed, retrieved.allowed)
  }

  @Test
  fun `test getAclRule not found`() {
    val result = storage.getAclRule("nonexistent", "topic/test")
    assertNull(result)
  }

  @Test
  fun `test removeAclRule`() {
    val rule = SubscribeAclRule(
      id = "test-rule-2",
      clientId = "client2",
      topicPattern = "topic/test",
      allowed = false,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)
    assertTrue(storage.removeAclRule("client2", "topic/test"))

    val retrieved = storage.getAclRule("client2", "topic/test")
    assertNull(retrieved)
  }

  @Test
  fun `test removeAclRuleById`() {
    val rule = SubscribeAclRule(
      id = "test-rule-3",
      clientId = "client3",
      topicPattern = "topic/remove",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)
    assertTrue(storage.removeAclRuleById("test-rule-3"))

    val retrieved = storage.getAclRule("client3", "topic/remove")
    assertNull(retrieved)
  }

  @Test
  fun `test updateAclRule`() {
    val rule = SubscribeAclRule(
      id = "test-rule-4",
      clientId = "client4",
      topicPattern = "topic/update",
      allowed = false,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)
    assertTrue(storage.updateAclRule("client4", "topic/update", true))

    val updated = storage.getAclRule("client4", "topic/update")
    assertNotNull(updated)
    assertTrue(updated!!.allowed)
  }

  @Test
  fun `test updateAclRuleById`() {
    val rule = SubscribeAclRule(
      id = "test-rule-5",
      clientId = "client5",
      topicPattern = "topic/update-by-id",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule)
    assertTrue(storage.updateAclRuleById("test-rule-5", false))

    val updated = storage.getAclRule("client5", "topic/update-by-id")
    assertNotNull(updated)
    assertFalse(updated!!.allowed)
  }

  @Test
  fun `test getClientAclRules`() {
    val rule1 = SubscribeAclRule(
      id = "test-rule-6",
      clientId = "client6",
      topicPattern = "topic/1",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )
    val rule2 = SubscribeAclRule(
      id = "test-rule-7",
      clientId = "client6",
      topicPattern = "topic/2",
      allowed = false,
      createdAt = System.currentTimeMillis()
    )

    storage.saveAclRule(rule1)
    storage.saveAclRule(rule2)

    val clientRules = storage.getClientAclRules("client6")
    assertEquals(2, clientRules.size)
    assertTrue(clientRules.containsKey("topic/1"))
    assertTrue(clientRules.containsKey("topic/2"))
    assertTrue(clientRules["topic/1"]!!.allowed)
    assertFalse(clientRules["topic/2"]!!.allowed)
  }

  @Test
  fun `test getClientAclRules empty`() {
    val clientRules = storage.getClientAclRules("nonexistent")
    assertTrue(clientRules.isEmpty())
  }

  @Test
  fun `test persistence after restart`() {
    val rule = SubscribeAclRule(
      id = "persist-rule-1",
      clientId = "persist-client",
      topicPattern = "persist/topic",
      allowed = true,
      createdAt = System.currentTimeMillis()
    )
    // Restart and verify persistence
    restartIgniteAndVerifyPersistence(
      setupBlock = {
        storage.saveAclRule(rule)
      },
      verificationBlock = {
        val retrieved = storage.getAclRule("persist-client", "persist/topic")
        assertNotNull(retrieved)
        assertEquals(rule.clientId, retrieved!!.clientId)
        assertEquals(rule.topicPattern, retrieved.topicPattern)
        assertEquals(rule.allowed, retrieved.allowed)
      }
    )
  }

  @Test
  fun `test multiple rules persistence`() {
    val rules = listOf(
      SubscribeAclRule("client-a", "topic/a", true, System.currentTimeMillis(), "persist-rule-2"),
      SubscribeAclRule("client-b", "topic/b", false, System.currentTimeMillis(), "persist-rule-3" ),
      SubscribeAclRule("client-c", "topic/c", true, System.currentTimeMillis(), "persist-rule-4")
    )

    restartIgniteAndVerifyPersistence(
      setupBlock = {
        rules.forEach { storage.saveAclRule(it) }
      },
      verificationBlock = {
        rules.forEach { rule ->
          val retrieved = storage.getAclRule(rule.clientId, rule.topicPattern)
          assertNotNull(retrieved, "Rule for ${rule.clientId}/${rule.topicPattern} should persist")
          assertEquals(rule.allowed, retrieved!!.allowed)
        }
      }
    )
  }

  @Test
  fun `test getAllAclRules returns all rules`() {
    val rules = listOf(
      SubscribeAclRule(
        id = "rule-all-1",
        clientId = "client-all-1",
        topicPattern = "topic/alpha",
        allowed = true,
        createdAt = System.currentTimeMillis()
      ),
      SubscribeAclRule(
        id = "rule-all-2",
        clientId = "client-all-2",
        topicPattern = "topic/beta",
        allowed = false,
        createdAt = System.currentTimeMillis()
      ),
      SubscribeAclRule(
        id = "rule-all-3",
        clientId = "client-all-3",
        topicPattern = "topic/gamma",
        allowed = true,
        createdAt = System.currentTimeMillis()
      )
    )

    rules.forEach { storage.saveAclRule(it) }

    val allRules = storage.getAllAclRules()
    assertEquals(3, allRules.size)

    val ruleA = allRules.find { it.clientId == "client-all-1" }
    assertNotNull(ruleA)
    assertEquals("topic/alpha", ruleA!!.topicPattern)
    assertTrue(ruleA.allowed)

    val ruleB = allRules.find { it.clientId == "client-all-2" }
    assertNotNull(ruleB)
    assertEquals("topic/beta", ruleB!!.topicPattern)
    assertFalse(ruleB.allowed)

    val ruleC = allRules.find { it.clientId == "client-all-3" }
    assertNotNull(ruleC)
    assertEquals("topic/gamma", ruleC!!.topicPattern)
    assertTrue(ruleC.allowed)
  }

  @Test
  fun `test getAllAclRules returns empty list when no rules`() {
    val allRules = storage.getAllAclRules()
    assertTrue(allRules.isEmpty())
  }
}
