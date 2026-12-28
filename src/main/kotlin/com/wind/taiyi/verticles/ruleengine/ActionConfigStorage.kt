package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.storage.ActionConfigStorage as ActionConfigStorageInterface
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap

/**
 * Action 配置内存存储（全局单例）
 *
 * 实现 ActionConfigStorage 接口的内存版本，
 * 可替换为 Ignite 持久化实现
 */
object ActionConfigStorage : ActionConfigStorageInterface {
    private val logger = LoggerFactory.getLogger(ActionConfigStorage::class.java)
    private val configs = ConcurrentHashMap<String, ActionConfig>()

    override fun saveActionConfig(config: ActionConfig): Boolean {
        configs[config.id] = config
        logger.debug("Saved action config: ${config.id}")
        return true
    }

    override fun getActionConfig(actionId: String): ActionConfig? {
        return configs[actionId]
    }

    override fun updateActionConfig(actionId: String, config: ActionConfig): Boolean {
        if (!configs.containsKey(actionId)) return false
        configs[actionId] = config
        logger.debug("Updated action config: $actionId")
        return true
    }

    override fun replaceActionConfig(expected: ActionConfig, replacement: ActionConfig): Boolean {
        require(expected.id == replacement.id) { "Action ID cannot change during replacement" }
        return configs.replace(expected.id, expected, replacement)
    }

    override fun deleteActionConfig(actionId: String): Boolean {
        configs.remove(actionId)
        logger.debug("Deleted action config: $actionId")
        return true
    }

    override fun getAllActionConfigs(): List<ActionConfig> {
        return configs.values.toList()
    }

    override fun getActionConfigsByConnectorId(connectorId: String): List<ActionConfig> {
        return configs.values.filter { it.connectorId == connectorId }
    }

    fun getActionConfigsByRuleId(ruleId: String): List<ActionConfig> {
        return configs.values.filter { it.id.startsWith("$ruleId-") }
    }

    fun cleanupAll() {
        configs.clear()
    }
}
