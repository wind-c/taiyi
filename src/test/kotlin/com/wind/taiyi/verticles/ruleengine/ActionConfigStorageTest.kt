package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.RetryConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/**
 * ActionConfigStorage 单元测试
 *
 * TDD: 先定义存储接口的期望行为，再驱动实现
 */
class ActionConfigStorageTest {

    @BeforeEach
    fun setUp() {
        ActionConfigStorage.cleanupAll()
    }

    @Test
    fun `test save and get action config`() {
        val config = createActionConfig("action-1", "Forward to Kafka", ActionType.MESSAGE_FORWARD)
        val result = ActionConfigStorage.saveActionConfig(config)

        assertTrue(result)
        val retrieved = ActionConfigStorage.getActionConfig("action-1")
        assertNotNull(retrieved)
        assertEquals("action-1", retrieved!!.id)
        assertEquals("Forward to Kafka", retrieved.name)
        assertEquals(ActionType.MESSAGE_FORWARD, retrieved.type)
    }

    @Test
    fun `test get non-existent action config returns null`() {
        assertNull(ActionConfigStorage.getActionConfig("non-existent"))
    }

    @Test
    fun `test remove action config`() {
        val config = createActionConfig("action-2", "Transform", ActionType.MESSAGE_TRANSFORM)
        ActionConfigStorage.saveActionConfig(config)

        assertTrue(ActionConfigStorage.deleteActionConfig("action-2"))
        assertNull(ActionConfigStorage.getActionConfig("action-2"))
    }

    @Test
    fun `conditional replacement rejects stale or deleted action snapshots`() {
        val original = createActionConfig("replace-action", "Original", ActionType.MESSAGE_FORWARD)
        ActionConfigStorage.saveActionConfig(original)
        val snapshot = requireNotNull(ActionConfigStorage.getActionConfig(original.id))
        val rotated = createActionConfig(original.id, "Rotated", ActionType.MESSAGE_TRANSFORM)

        assertTrue(ActionConfigStorage.replaceActionConfig(snapshot, rotated))
        assertFalse(ActionConfigStorage.replaceActionConfig(snapshot, original))
        assertEquals("Rotated", ActionConfigStorage.getActionConfig(original.id)?.name)

        ActionConfigStorage.deleteActionConfig(original.id)
        assertFalse(ActionConfigStorage.replaceActionConfig(rotated, original))
        assertNull(ActionConfigStorage.getActionConfig(original.id))
    }

    @Test
    fun `test get all action configs`() {
        ActionConfigStorage.saveActionConfig(createActionConfig("a1", "Forward", ActionType.MESSAGE_FORWARD))
        ActionConfigStorage.saveActionConfig(createActionConfig("a2", "Transform", ActionType.MESSAGE_TRANSFORM))
        ActionConfigStorage.saveActionConfig(createActionConfig("a3", "Batch", ActionType.BATCH_SEND))

        val all = ActionConfigStorage.getAllActionConfigs()
        assertEquals(3, all.size)
    }

    @Test
    fun `test cleanup all action configs`() {
        ActionConfigStorage.saveActionConfig(createActionConfig("a1", "Forward", ActionType.MESSAGE_FORWARD))
        ActionConfigStorage.saveActionConfig(createActionConfig("a2", "Transform", ActionType.MESSAGE_TRANSFORM))

        ActionConfigStorage.cleanupAll()
        assertTrue(ActionConfigStorage.getAllActionConfigs().isEmpty())
    }

    @Test
    fun `test overwrite existing config`() {
        val config1 = createActionConfig("action-1", "Original", ActionType.MESSAGE_FORWARD)
        ActionConfigStorage.saveActionConfig(config1)

        val config2 = createActionConfig("action-1", "Updated", ActionType.MESSAGE_TRANSFORM)
        ActionConfigStorage.saveActionConfig(config2)

        val retrieved = ActionConfigStorage.getActionConfig("action-1")
        assertEquals("Updated", retrieved!!.name)
        assertEquals(ActionType.MESSAGE_TRANSFORM, retrieved.type)
    }

    private fun createActionConfig(id: String, name: String, type: ActionType): ActionConfig {
        return ActionConfig(
            id = id,
            name = name,
            type = type,
            connectorId = "connector-1",
            actionParams = mapOf("target" to "test/topic"),
            retry = RetryConfig(),
            executionMode = ExecutionMode.SEQUENTIAL,
            enabled = true
        )
    }
}
