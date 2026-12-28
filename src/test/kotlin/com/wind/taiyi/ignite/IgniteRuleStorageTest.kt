package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ignite.IgniteRuleStorage
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*

class IgniteRuleStorageTest : AbstractIgniteTest() {
    private lateinit var storage: IgniteRuleStorage

    private val ruleCache = CacheConfig(
        name = "RULE",
        cacheMode = "PARTITIONED",
        backups = 0,
        atomicityMode = "ATOMIC",
        writeSynchronizationMode = "PRIMARY_SYNC",
        statisticsEnabled = true,
        indexedTypes = emptyList(),
        expiryPolicy = null,
        evictionPolicy = null
    )

    override fun getTestSuffix() = "rule"

    override fun afterStart() {
        storage = IgniteRuleStorage(ignite, ruleCache)
    }

    override fun beforeCleanup() {
        storage.cache.clear()
    }

    @Test
    fun `test saveRule creates new rule`() {
        val rule = RuleConfig(
            ruleId = "rule-001",
            name = "Test Rule",
            script = "SELECT * FROM messages WHERE topic = 'test'",
            actionIds = listOf("action-001", "action-002"),
            topicFilter = "test/+",
            eventType = EventType.MESSAGE_PUBLISH,
            conditionType = RuleConditionType.SQL,
            enabled = true,
            priority = 10,
            description = "Test rule for unit testing"
        )

        val result = storage.saveRule(rule)
        assertTrue(result)

        val retrieved = storage.getRule("rule-001")
        assertNotNull(retrieved)
        assertEquals("rule-001", retrieved!!.ruleId)
        assertEquals("Test Rule", retrieved.name)
        assertEquals("SELECT * FROM messages WHERE topic = 'test'", retrieved.script)
        assertEquals(listOf("action-001", "action-002"), retrieved.actionIds)
        assertEquals("test/+", retrieved.topicFilter)
        assertEquals(EventType.MESSAGE_PUBLISH, retrieved.eventType)
        assertEquals(RuleConditionType.SQL, retrieved.conditionType)
        assertTrue(retrieved.enabled)
        assertEquals(10, retrieved.priority)
        assertEquals("Test rule for unit testing", retrieved.description)
    }

    @Test
    fun `test getRule returns null for non-existent rule`() {
        val result = storage.getRule("non-existent")
        assertNull(result)
    }

    @Test
    fun `test updateRule modifies existing rule`() {
        val rule = RuleConfig(
            ruleId = "rule-update",
            name = "Original Rule",
            script = "original script",
            actionIds = listOf("action-001"),
            enabled = true,
            priority = 5
        )

        storage.saveRule(rule)

        val updatedRule = rule.copy(
            name = "Updated Rule",
            script = "updated script",
            actionIds = listOf("action-001", "action-002"),
            priority = 15
        )

        val result = storage.updateRule("rule-update", updatedRule)
        assertTrue(result)

        val retrieved = storage.getRule("rule-update")
        assertNotNull(retrieved)
        assertEquals("Updated Rule", retrieved!!.name)
        assertEquals("updated script", retrieved.script)
        assertEquals(listOf("action-001", "action-002"), retrieved.actionIds)
        assertEquals(15, retrieved.priority)
    }

    @Test
    fun `test updateRule returns false for non-existent rule`() {
        val rule = RuleConfig(
            ruleId = "non-existent",
            name = "Non-existent Rule",
            script = "script",
            actionIds = emptyList()
        )

        val result = storage.updateRule("non-existent", rule)
        assertFalse(result)
    }

    @Test
    fun `test deleteRule removes existing rule`() {
        val rule = RuleConfig(
            ruleId = "rule-delete",
            name = "Rule to Delete",
            script = "script",
            actionIds = emptyList()
        )

        storage.saveRule(rule)
        assertNotNull(storage.getRule("rule-delete"))

        val result = storage.deleteRule("rule-delete")
        assertTrue(result)

        assertNull(storage.getRule("rule-delete"))
    }

    @Test
    fun `test deleteRule returns false for non-existent rule`() {
        val result = storage.deleteRule("non-existent")
        assertFalse(result)
    }

    @Test
    fun `test enableRule and disableRule`() {
        val rule = RuleConfig(
            ruleId = "rule-toggle",
            name = "Toggle Rule",
            script = "script",
            actionIds = emptyList(),
            enabled = true
        )

        storage.saveRule(rule)

        // Test disable
        val disableResult = storage.disableRule("rule-toggle")
        assertTrue(disableResult)

        val disabledRule = storage.getRule("rule-toggle")
        assertNotNull(disabledRule)
        assertFalse(disabledRule!!.enabled)

        // Test enable
        val enableResult = storage.enableRule("rule-toggle")
        assertTrue(enableResult)

        val enabledRule = storage.getRule("rule-toggle")
        assertNotNull(enabledRule)
        assertTrue(enabledRule!!.enabled)
    }

    @Test
    fun `test getRulesByEventType returns only enabled rules ordered by priority`() {
        // Create rules with different event types and priorities
        val rule1 = RuleConfig(
            ruleId = "rule-1",
            name = "High Priority Rule",
            script = "script1",
            actionIds = emptyList(),
            eventType = EventType.MESSAGE_PUBLISH,
            enabled = true,
            priority = 100
        )

        val rule2 = RuleConfig(
            ruleId = "rule-2",
            name = "Low Priority Rule",
            script = "script2",
            actionIds = emptyList(),
            eventType = EventType.MESSAGE_PUBLISH,
            enabled = true,
            priority = 10
        )

        val rule3 = RuleConfig(
            ruleId = "rule-3",
            name = "Disabled Rule",
            script = "script3",
            actionIds = emptyList(),
            eventType = EventType.MESSAGE_PUBLISH,
            enabled = false,
            priority = 200
        )

        val rule4 = RuleConfig(
            ruleId = "rule-4",
            name = "Different Event Type",
            script = "script4",
            actionIds = emptyList(),
            eventType = EventType.MESSAGE_RECEIVE,
            enabled = true,
            priority = 150
        )

        storage.saveRule(rule1)
        storage.saveRule(rule2)
        storage.saveRule(rule3)
        storage.saveRule(rule4)

        val publishRules = storage.getRulesByEventType(EventType.MESSAGE_PUBLISH)
        assertEquals(2, publishRules.size)

        // Should be ordered by priority DESC
        assertEquals("High Priority Rule", publishRules[0].name)
        assertEquals(100, publishRules[0].priority)
        assertEquals("Low Priority Rule", publishRules[1].name)
        assertEquals(10, publishRules[1].priority)

        // Verify disabled rule is not included
        assertFalse(publishRules.any { it.ruleId == "rule-3" })
    }

    @Test
    fun `test getAllEnabledRules returns only enabled rules ordered by priority`() {
        val rule1 = RuleConfig(
            ruleId = "enabled-1",
            name = "Enabled Rule 1",
            script = "script1",
            actionIds = emptyList(),
            enabled = true,
            priority = 50
        )

        val rule2 = RuleConfig(
            ruleId = "disabled-1",
            name = "Disabled Rule",
            script = "script2",
            actionIds = emptyList(),
            enabled = false,
            priority = 100
        )

        val rule3 = RuleConfig(
            ruleId = "enabled-2",
            name = "Enabled Rule 2",
            script = "script3",
            actionIds = emptyList(),
            enabled = true,
            priority = 75
        )

        storage.saveRule(rule1)
        storage.saveRule(rule2)
        storage.saveRule(rule3)

        val enabledRules = storage.getAllEnabledRules()
        assertEquals(2, enabledRules.size)

        // Should be ordered by priority DESC
        assertEquals("Enabled Rule 2", enabledRules[0].name)
        assertEquals(75, enabledRules[0].priority)
        assertEquals("Enabled Rule 1", enabledRules[1].name)
        assertEquals(50, enabledRules[1].priority)

        // Verify disabled rule is not included
        assertFalse(enabledRules.any { it.ruleId == "disabled-1" })
    }

    @Test
    fun `test getAllRules returns all rules ordered by priority`() {
        val rule1 = RuleConfig(
            ruleId = "all-1",
            name = "Rule 1",
            script = "script1",
            actionIds = emptyList(),
            enabled = true,
            priority = 30
        )

        val rule2 = RuleConfig(
            ruleId = "all-2",
            name = "Rule 2",
            script = "script2",
            actionIds = emptyList(),
            enabled = false,
            priority = 90
        )

        val rule3 = RuleConfig(
            ruleId = "all-3",
            name = "Rule 3",
            script = "script3",
            actionIds = emptyList(),
            enabled = true,
            priority = 60
        )

        storage.saveRule(rule1)
        storage.saveRule(rule2)
        storage.saveRule(rule3)

        val allRules = storage.getAllRules()
        assertEquals(3, allRules.size)

        // Should be ordered by priority DESC
        assertEquals("Rule 2", allRules[0].name)
        assertEquals(90, allRules[0].priority)
        assertEquals("Rule 3", allRules[1].name)
        assertEquals(60, allRules[1].priority)
        assertEquals("Rule 1", allRules[2].name)
        assertEquals(30, allRules[2].priority)
    }

    @Test
    fun `test persistence after restart`() {
        restartIgniteAndVerifyPersistence(
            setupBlock = {
                val rule = RuleConfig(
                    ruleId = "persist-rule",
                    name = "Persistence Rule",
                    script = "SELECT * FROM test",
                    actionIds = listOf("action-001"),
                    eventType = EventType.MESSAGE_PUBLISH,
                    enabled = true,
                    priority = 25,
                    description = "Rule for persistence testing"
                )

                storage.saveRule(rule)
            },
            verificationBlock = {
                val retrieved = storage.getRule("persist-rule")
                assertNotNull(retrieved)
                assertEquals("persist-rule", retrieved!!.ruleId)
                assertEquals("Persistence Rule", retrieved.name)
                assertEquals("SELECT * FROM test", retrieved.script)
                assertEquals(listOf("action-001"), retrieved.actionIds)
                assertEquals(EventType.MESSAGE_PUBLISH, retrieved.eventType)
                assertTrue(retrieved.enabled)
                assertEquals(25, retrieved.priority)
                assertEquals("Rule for persistence testing", retrieved.description)
            }
        )
    }

    @Test
    fun `test updateRule persistence`() {
        restartIgniteAndVerifyPersistence(
            setupBlock = {
                val rule = RuleConfig(
                    ruleId = "update-persist",
                    name = "Original Rule",
                    script = "original script",
                    actionIds = listOf("action-001"),
                    enabled = true,
                    priority = 10
                )

                storage.saveRule(rule)

                val updatedRule = rule.copy(
                    name = "Updated Rule",
                    script = "updated script",
                    priority = 50
                )

                storage.updateRule("update-persist", updatedRule)
            },
            verificationBlock = {
                val retrieved = storage.getRule("update-persist")
                assertNotNull(retrieved)
                assertEquals("Updated Rule", retrieved!!.name)
                assertEquals("updated script", retrieved.script)
                assertEquals(50, retrieved.priority)
            }
        )
    }

    @Test
    fun `test deleteRule persistence`() {
        restartIgniteAndVerifyPersistence(
            setupBlock = {
                val rule = RuleConfig(
                    ruleId = "delete-persist",
                    name = "Rule to Delete",
                    script = "script",
                    actionIds = emptyList()
                )

                storage.saveRule(rule)
                storage.deleteRule("delete-persist")
            },
            verificationBlock = {
                val retrieved = storage.getRule("delete-persist")
                assertNull(retrieved)
            }
        )
    }

    @Test
    fun `test enableDisableRule persistence`() {
        restartIgniteAndVerifyPersistence(
            setupBlock = {
                val rule = RuleConfig(
                    ruleId = "toggle-persist",
                    name = "Toggle Rule",
                    script = "script",
                    actionIds = emptyList(),
                    enabled = true
                )

                storage.saveRule(rule)
                storage.disableRule("toggle-persist")
            },
            verificationBlock = {
                val retrieved = storage.getRule("toggle-persist")
                assertNotNull(retrieved)
                assertFalse(retrieved!!.enabled)
            }
        )
    }
}