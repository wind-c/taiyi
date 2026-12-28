package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.Application
import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.storage.ActionConfigStorage as ActionConfigStorageInterface
import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import com.wind.taiyi.verticles.ruleengine.strategy.ParallelExecutionStrategy
import com.wind.taiyi.verticles.ruleengine.strategy.SerialExecutionStrategy
import com.wind.taiyi.verticles.ruleengine.strategy.SerialFailureStrategy
import io.vertx.core.eventbus.EventBus
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.CancellationException
import org.slf4j.LoggerFactory

/**
 * 规则引擎核心处理管道
 *
 * 数据流: MQTT 事件 -> Topic匹配 -> 规则评估 -> 动作执行
 */
class RuleEnginePipeline internal constructor(
    private val ruleFactory: RuleFactory,
    private val actionFactory: ActionFactory,
    private val actionExecutor: ActionExecutor,
    private val topicFilterTree: RuleTopicFilterTree,
    private val actionConfigStorage: ActionConfigStorageInterface,
    private val executionTracker: RuleExecutionTracker? = null
) {
    constructor(
        ruleFactory: RuleFactory,
        actionFactory: ActionFactory,
        actionExecutor: ActionExecutor,
        topicFilterTree: RuleTopicFilterTree,
        actionConfigStorage: ActionConfigStorageInterface
    ) : this(ruleFactory, actionFactory, actionExecutor, topicFilterTree, actionConfigStorage, null)

    private val logger = LoggerFactory.getLogger(RuleEnginePipeline::class.java)

    /**
     * 处理 MQTT 事件的核心管道
     *
     * @param event MQTT 事件
     * @param eventBus Vert.x EventBus 实例
     */
    suspend fun process(event: MqttEvent, eventBus: EventBus) {
        val epoch = executionTracker?.enter()
        try {
            processTracked(event, eventBus)
        } finally {
            if (epoch != null) executionTracker?.exit(epoch)
        }
    }

    private suspend fun processTracked(event: MqttEvent, eventBus: EventBus) {
        val startTime = System.nanoTime()

        logger.debug("Pipeline processing event: type={}, clientid={}", event.eventType, event.clientid)

        val eventType = mapEventType(event.eventType) ?: return
        val topic = extractTopic(event)
        val matchedRuleIds = if (topic == null) {
            ruleFactory.getRulesByEventType(eventType).map { it.config.ruleId }
        } else {
            topicFilterTree.findMatches(topic).keys
        }

        if (matchedRuleIds.isEmpty()) return

        // Step 3: 对每个匹配规则，评估并执行
        val eventData = event.toSqlContext()

        for (ruleId in matchedRuleIds) {
            val rule = ruleFactory.get(ruleId) ?: continue
            if (rule.config.eventType != eventType) continue
            try {
                // 评估规则条件
                val (matched, selectResult) = rule.evaluate(eventData)
                Application.metricsCollector?.incrementRulesEvaluated()

                if (!matched) continue

                Application.metricsCollector?.incrementRulesMatched()

                // 构建 RuleContext
                // SELECT * 时 selectResult 为空 Map，应 fallback 到完整 eventData
                val ruleMessage = (selectResult?.takeIf { it.isNotEmpty() } ?: eventData.map).toMutableMap()
                val context = RuleContext(
                    eventBus = eventBus,
                    clientId = event.clientid,
                    mqttEvent = event,
                    eventData = eventData,
                    ruleMessage = ruleMessage,
                    matchedRuleId = ruleId
                )

                // 获取并执行动作
                executeActions(context, rule.config.actionIds)

            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Rule $ruleId execution failed", e)
                Application.metricsCollector?.incrementActionsFailed()
            }
        }

        // 记录规则处理耗时
        val durationMicros = (System.nanoTime() - startTime) / 1_000
        Application.metricsCollector?.recordRuleProcessingTime(durationMicros)
    }

    /**
     * 执行动作链
     */
    private suspend fun executeActions(context: RuleContext, actionIds: List<String>) {
        // 获取已创建的 Action 实例
        val actions = actionIds.mapNotNull { actionId ->
            actionFactory.get(actionId)
        }

        if (actions.isEmpty()) {
            logger.debug("No cached actions found, attempting to load from storage for: {}", actionIds)
            // 尝试从存储加载并创建
            val loadedActions = actionIds.mapNotNull { actionId ->
                awaitStorageOperation { actionConfigStorage.getActionConfig(actionId) }?.takeIf { it.enabled }?.let { config ->
                    actionFactory.create(config).getOrNull()
                }
            }
            if (loadedActions.isEmpty()) {
                logger.warn("No actions found for ids: $actionIds")
                return
            }
            executeActionChain(context, loadedActions)
            return
        }

        executeActionChain(context, actions)
    }

    /**
     * 执行动作链 — 根据执行模式选择策略
     */
    private suspend fun executeActionChain(context: RuleContext, actions: List<Action>) {
        val strategy = when (actions.first().config.executionMode) {
            ExecutionMode.PARALLEL -> ParallelExecutionStrategy.INSTANCE
            ExecutionMode.SEQUENTIAL -> SerialExecutionStrategy.INSTANCE
        }

        val result = actionExecutor.executeActions<Any>(
            context = context,
            actions = actions,
            strategy = strategy,
            failureStrategy = SerialFailureStrategy.ABORT
        )

        if (result.isFailure) {
            logger.error(
                "Actions execution framework failed for rule ${context.matchedRuleId}: ${result.exceptionOrNull()?.message}",
                result.exceptionOrNull()
            )
            Application.metricsCollector?.incrementActionsFailed()
        } else {
            // executeActions 返回 Result<List<Result<T>>>，外层 Result 总是 success
            // 需要检查内层每个 action 的 Result 是否失败
            val actionResults = result.getOrDefault(emptyList())
            val failedAction = actionResults.firstOrNull { it.isFailure }
            if (failedAction != null) {
                logger.error(
                    "Action failed for rule ${context.matchedRuleId}: ${failedAction.exceptionOrNull()?.message}",
                    failedAction.exceptionOrNull()
                )
                Application.metricsCollector?.incrementActionsFailed()
            } else {
                logger.debug("Actions executed successfully for rule {}", context.matchedRuleId)
                Application.metricsCollector?.incrementActionsExecuted()
            }
        }
    }

    /**
     * 从事件中提取 topic
     */
    private fun extractTopic(event: MqttEvent): String? {
        return when (event) {
            is MqttPublishEvent -> event.topic
            is MessageReceiveEvent -> event.topic
            is MqttSubscribeEvent -> event.topic_filter
            is MqttUnsubscribeEvent -> event.topic_filter
            else -> null
        }
    }

    /**
     * 将事件类型字符串映射为 EventType 枚举
     */
    private fun mapEventType(eventTypeStr: String): EventType? {
        return when (eventTypeStr) {
            "message.publish" -> EventType.MESSAGE_PUBLISH
            "message.receive" -> EventType.MESSAGE_RECEIVE
            "session.subscribed" -> EventType.CLIENT_SUBSCRIBE
            "session.unsubscribed" -> EventType.CLIENT_UNSUBSCRIBE
            "client.connected" -> EventType.CLIENT_CONNECT
            "client.disconnected" -> EventType.CLIENT_DISCONNECT
            else -> null
        }
    }
}

