package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.BatchSendAction
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.RuleInputConnector
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.vertx.core.Future
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

/**
 * Epoch-based in-flight execution tracker for rule pipelines.
 *
 * Active rule executions acquire the current epoch. Before closing or cleaning up
 * detached actions/connectors during hot-reload, [awaitDrainOfCurrentEpoch] advances
 * the epoch and waits only for executions in epochs <= the retired epoch so new
 * executions on unrelated rules never starve the drain.
 */
internal class RuleExecutionTracker(
    private val drainTimeoutMs: Long = DEFAULT_DRAIN_TIMEOUT_MS
) {
    private val lock = Object()
    private var currentEpoch: Long = 0L
    private val activeByEpoch = HashMap<Long, Int>()

    fun enter(): Long = synchronized(lock) {
        val epoch = currentEpoch
        activeByEpoch[epoch] = (activeByEpoch[epoch] ?: 0) + 1
        epoch
    }

    fun exit(epoch: Long) {
        synchronized(lock) {
            val remaining = (activeByEpoch[epoch] ?: 0) - 1
            if (remaining <= 0) {
                activeByEpoch.remove(epoch)
                lock.notifyAll()
            } else {
                activeByEpoch[epoch] = remaining
            }
        }
    }

    fun awaitDrainOfCurrentEpoch(): Boolean {
        val deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(drainTimeoutMs)
        synchronized(lock) {
            val targetEpoch = currentEpoch
            currentEpoch = targetEpoch + 1L
            while (activeByEpoch.keys.any { it <= targetEpoch }) {
                val remainingNanos = deadlineNanos - System.nanoTime()
                if (remainingNanos <= 0L) return false
                val waitMs = remainingNanos / 1_000_000L
                val waitNs = (remainingNanos % 1_000_000L).toInt()
                lock.wait(waitMs, waitNs)
            }
            return true
        }
    }

    companion object {
        const val DEFAULT_DRAIN_TIMEOUT_MS = 10_000L
    }
}

/** 在配置owner的worker上差量应用已完整读取的配置，保留无关运行实例及其批量状态，并排空待退役实例的在途执行。 */
internal class RuleRuntimeConfigSync(
    private val camelContext: CamelContext,
    private val topicFilterTree: RuleTopicFilterTree,
    private val executionTracker: RuleExecutionTracker? = null
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    fun apply(
        connectors: List<ConnectorConfig>,
        actions: List<ActionConfig>,
        rules: List<RuleConfig>,
        acceptInputRecord: ((JsonObject) -> Future<Void>)? = null
    ) {
        // 三类输入先全部复制/索引，构建快照失败时尚未触碰运行态。
        val desiredConnectors = connectors.associate { config ->
            config.id to ConnectorConfig(config.id, config.name, config.type, config.configParams.toMap())
        }
        val desiredActions = actions.filter { it.enabled }.associate { config ->
            config.id to ActionConfig(config.id, config.name, config.type, config.connectorId,
                config.actionParams.toMap(), config.retry, config.executionMode, config.enabled)
        }
        val desiredRules = rules.filter { it.enabled }.associate { it.ruleId to it.copy(actionIds = it.actionIds.toList()) }
        val currentConnectors = ConnectorFactory.getAll().associateBy { it.config.id }
        val currentActions = ActionFactory.getAll().associateBy { it.config.id }
        val currentRules = RuleFactory.getAllRules().associateBy { it.config.ruleId }

        val changedConnectors = (currentConnectors.keys + desiredConnectors.keys).filterTo(mutableSetOf()) { id ->
            !sameConnector(currentConnectors[id]?.config, desiredConnectors[id])
        }
        val changedActions = (currentActions.keys + desiredActions.keys).filterTo(mutableSetOf()) { id ->
            val current = currentActions[id]?.config
            val desired = desiredActions[id]
            !sameAction(current, desired) || current?.connectorId in changedConnectors || desired?.connectorId in changedConnectors
        }

        // Phase 1: Detach changed actions/connectors so no new execution can acquire them.
        val retiredActions = mutableListOf<Action>()
        changedActions.forEach { id -> ActionFactory.detach(id)?.let(retiredActions::add) }
        val retiredConnectors = mutableListOf<Pair<String, Connector>>()
        changedConnectors.forEach { id -> ConnectorFactory.detach(id)?.let { retiredConnectors.add(id to it) } }

        // Phase 2: Wait for in-flight executions from prior epochs before retiring resources.
        if (retiredActions.isNotEmpty() || retiredConnectors.isNotEmpty()) {
            val drained = executionTracker?.awaitDrainOfCurrentEpoch() ?: true
            if (!drained) {
                logger.warn("Timed out draining in-flight rule executions before retiring {} actions and {} connectors",
                    retiredActions.size, retiredConnectors.size)
            }
            retiredActions.forEach { action ->
                if (action is BatchSendAction) {
                    runCatching { action.close() }
                        .onFailure { logger.warn("Failed to close retired batch action {}", action.config.id, it) }
                }
            }
            retiredConnectors.forEach { (id, connector) ->
                runCatching { connector.cleanup() }
                    .onFailure { logger.warn("Failed to cleanup retired connector: {}", id, it) }
            }
        }

        // Phase 3: Install new/updated connectors, actions, and rules.
        for (id in changedConnectors) {
            val config = desiredConnectors[id] ?: continue
            runCatching {
                ConnectorFactory.create(config, camelContext).getOrThrow().registerToCamelRegistry()
            }.onFailure { failure ->
                // 构造已发布但注册失败的半成品也必须撤销；错误不扩散到无关组件。
                ConnectorFactory.remove(id)
                logger.error("Failed to synchronize connector {}", id, failure)
            }
        }
        for (id in changedActions) {
            // 排除Connector替换期间cache-miss路径创建的旧绑定；此后创建只解析新Connector。
            ActionFactory.remove(id)
            desiredActions[id]?.let { config ->
                ActionFactory.create(config).onFailure { failure ->
                    logger.warn("Failed to synchronize action {}", id, failure)
                }
            }
        }
        for (id in currentRules.keys + desiredRules.keys) {
            val current = currentRules[id]?.config
            val desired = desiredRules[id]
            if (current == desired) continue
            RuleFactory.remove(id)
            current?.takeIf { it.eventType.usesTopicFilter }?.let { topicFilterTree.unsubscribe(id, it.topicFilter) }
            if (desired != null) {
                RuleFactory.create(desired)
                    .onSuccess {
                        if (desired.eventType.usesTopicFilter) topicFilterTree.subscribe(id, desired.topicFilter)
                    }
                    .onFailure { failure -> logger.error("Failed to synchronize rule {}", id, failure) }
            }
        }
        // The first startup snapshot runs before the local event consumer is registered.
        if (acceptInputRecord == null) return
        ConnectorFactory.getAll().filterIsInstance<RuleInputConnector>().forEach { connector ->
            runCatching { connector.startRuleInput(acceptInputRecord) }.onFailure { cause ->
                ConnectorFactory.remove(connector.config.id)
                logger.error("Failed to start rule input {}", connector.config.id, cause)
            }
        }
    }

    private fun sameConnector(current: ConnectorConfig?, desired: ConnectorConfig?): Boolean =
        current != null && desired != null && current.id == desired.id && current.name == desired.name &&
            current.type == desired.type && current.configParams == desired.configParams

    private fun sameAction(current: ActionConfig?, desired: ActionConfig?): Boolean =
        current != null && desired != null && current.id == desired.id && current.name == desired.name &&
            current.type == desired.type && current.connectorId == desired.connectorId &&
            current.actionParams == desired.actionParams && current.retry == desired.retry &&
            current.executionMode == desired.executionMode && current.enabled == desired.enabled
}
