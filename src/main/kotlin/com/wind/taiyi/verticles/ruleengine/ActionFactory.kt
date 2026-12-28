package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.BatchSendAction
import com.wind.taiyi.verticles.ruleengine.action.MessageForwardAction
import com.wind.taiyi.verticles.ruleengine.action.MessageTransformAction
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import java.util.concurrent.ConcurrentHashMap

// 动作工厂：需要传入数据源缓存，根据动作配置创建实例
object ActionFactory {
    private val usedActions = ConcurrentHashMap<String, Action>()

    private val actionMap = ConcurrentHashMap<ActionType, (ActionConfig, Connector) -> Action>(mapOf(
        ActionType.MESSAGE_FORWARD to ::MessageForwardAction,
        ActionType.MESSAGE_TRANSFORM to ::MessageTransformAction,
        ActionType.BATCH_SEND to ::BatchSendAction
    ))

    fun create(actionConfig: ActionConfig): Result<Action> {
        return runCatching {
            usedActions[actionConfig.id]?.let { return@runCatching it }
            usedActions.computeIfAbsent(actionConfig.id) {
                // 在同key创建锁内解析依赖，避免等待中的创建晚发布已被替换的Connector。
                val connector = ConnectorFactory.get(actionConfig.connectorId)
                    ?: throw IllegalArgumentException("Connector not found: ${actionConfig.connectorId}")
                require(!connector.type.isRuleInput) { "Rule input connectors cannot be used by actions" }
                // 创建动作实例（不支持的类型抛异常，被runCatching捕获）
                actionMap[actionConfig.type]?.invoke(actionConfig, connector)
                    ?: throw IllegalArgumentException("Unsupported ActionType: ${actionConfig.type}")
            }
        }
    }

    fun register(type: ActionType, creator: (ActionConfig, Connector) -> Action) {
        actionMap[type] = creator
    }

    fun get(actionId: String): Action? {
        return usedActions[actionId]
    }

    internal fun getAll(): List<Action> = usedActions.values.toList()

    internal fun detach(actionId: String): Action? = usedActions.remove(actionId)

    fun remove(actionId: String) {
        (usedActions.remove(actionId) as? BatchSendAction)?.close()
    }

    fun cleanupAll() {
        usedActions.keys.toList().forEach(::remove)
    }

}
