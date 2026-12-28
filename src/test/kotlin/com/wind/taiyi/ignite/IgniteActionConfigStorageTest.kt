package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.ActionConfigStorage
import com.wind.taiyi.storage.ignite.IgniteActionConfigStorage
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.RetryConfig
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/**
 * IgniteActionConfigStorage 集成测试
 *
 * TDD: 定义 ActionConfig 持久化存储的期望行为
 */
class IgniteActionConfigStorageTest : AbstractIgniteTest() {

    override fun getTestSuffix(): String = "action-config"

    private lateinit var storage: ActionConfigStorage

    override fun afterIgniteStarted() {
        val cacheConfig = CacheConfig(
            name = "ACTION_CONFIGS",
            cacheMode = "PARTITIONED",
            backups = 0,
            atomicityMode = "ATOMIC",
            writeSynchronizationMode = "PRIMARY_SYNC",
            statisticsEnabled = false,
            indexedTypes = emptyList(),
            expiryPolicy = null,
            evictionPolicy = null
        )
        storage = IgniteActionConfigStorage(ignite, cacheConfig)
    }

    @Test
    fun `test save and retrieve action config`() {
        val config = createActionConfig("action-1", "Forward to Kafka", ActionType.MESSAGE_FORWARD)

        assertTrue(storage.saveActionConfig(config))

        val retrieved = storage.getActionConfig("action-1")
        assertNotNull(retrieved)
        assertEquals("action-1", retrieved!!.id)
        assertEquals("Forward to Kafka", retrieved.name)
        assertEquals(ActionType.MESSAGE_FORWARD, retrieved.type)
        assertEquals("kafka-1", retrieved.connectorId)
    }

    @Test
    fun `test get non-existent action config returns null`() {
        assertNull(storage.getActionConfig("non-existent"))
    }

    @Test
    fun `test update action config`() {
        val original = createActionConfig("action-2", "Original", ActionType.MESSAGE_FORWARD)
        storage.saveActionConfig(original)

        val updated = createActionConfig("action-2", "Updated", ActionType.MESSAGE_TRANSFORM)
        assertTrue(storage.updateActionConfig("action-2", updated))

        val retrieved = storage.getActionConfig("action-2")
        assertEquals("Updated", retrieved!!.name)
        assertEquals(ActionType.MESSAGE_TRANSFORM, retrieved.type)
    }

    @Test
    fun `test delete action config`() {
        val config = createActionConfig("action-3", "To Delete", ActionType.MESSAGE_FORWARD)
        storage.saveActionConfig(config)

        assertTrue(storage.deleteActionConfig("action-3"))
        assertNull(storage.getActionConfig("action-3"))
    }

    @Test
    fun `test get all action configs`() {
        val storedRetry = RetryConfig(4, 250L, 1.5)
        storage.saveActionConfig(createActionConfig("a1", "Forward", ActionType.MESSAGE_FORWARD, retry = storedRetry))
        storage.saveActionConfig(createActionConfig("a2", "Transform", ActionType.MESSAGE_TRANSFORM))

        val all = storage.getAllActionConfigs()
        assertEquals(2, all.size)
        assertEquals(storedRetry, all.single { it.id == "a1" }.retry)
    }

    @Test
    fun `test get action configs by connector id`() {
        val storedRetry = RetryConfig(4, 250L, 1.5)
        storage.saveActionConfig(createActionConfig("a1", "Forward", ActionType.MESSAGE_FORWARD, "conn-A", storedRetry))
        storage.saveActionConfig(createActionConfig("a2", "Transform", ActionType.MESSAGE_TRANSFORM, "conn-A"))
        storage.saveActionConfig(createActionConfig("a3", "Batch", ActionType.BATCH_SEND, "conn-B"))

        val connA = storage.getActionConfigsByConnectorId("conn-A")
        assertEquals(2, connA.size)
        assertTrue(connA.all { it.connectorId == "conn-A" })
        assertEquals(storedRetry, connA.single { it.id == "a1" }.retry)

        val connB = storage.getActionConfigsByConnectorId("conn-B")
        assertEquals(1, connB.size)
    }

    private fun createActionConfig(
        id: String,
        name: String,
        type: ActionType,
        connectorId: String = "kafka-1",
        retry: RetryConfig = RetryConfig()
    ): ActionConfig {
        return ActionConfig(
            id = id,
            name = name,
            type = type,
            connectorId = connectorId,
            actionParams = mapOf("target" to "test/topic"),
            retry = retry,
            executionMode = ExecutionMode.SEQUENTIAL,
            enabled = true
        )
    }
}
