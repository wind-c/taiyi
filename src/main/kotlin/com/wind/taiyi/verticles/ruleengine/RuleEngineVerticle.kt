package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.storage.ActionConfigStorage as ActionConfigStorageInterface
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.ConnectorConfigStorage
import com.wind.taiyi.storage.RuleStorage
import com.wind.taiyi.storage.ignite.CacheEventHandler
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.RuleInputConnector
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.strategy.SerialExecutionStrategy
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.core.eventbus.Message
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.coAwait
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.awaitStorageOperation
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import org.apache.camel.component.vertx.VertxComponent
import org.apache.camel.impl.DefaultCamelContext
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import javax.cache.event.CacheEntryEvent

/**
 * 规则引擎 Verticle
 *
 * 职责：
 * 1. 启动时加载并编译所有已保存的规则
 * 2. 注册 EventBus 消费者，接入 MQTT 事件
 * 3. 通过 RuleEnginePipeline 处理事件
 * 4. 提供规则/连接器/Action 的 CRUD 管理 API
 */
class RuleEngineVerticle : CoroutineVerticle(), CoroutineEventBusSupport {
    companion object {
        private const val CONFIG_RELOAD_ADDRESS = "rule.engine.config.reload"
        private const val CONFIG_SYNC_RETRY_DELAY_MS = 1_000L
        private val runtimeOwner = AtomicReference<RuleEngineVerticle>()
    }

    private val logger = LoggerFactory.getLogger(RuleEngineVerticle::class.java)
    private val eventFailureCount = AtomicLong()
    private val configChanges = Channel<Unit>(Channel.CONFLATED)
    private val consumers = mutableListOf<MessageConsumer<JsonObject>>()
    private val cacheListeners = mutableListOf<AutoCloseable>()
    private lateinit var requestJob: Job
    @Volatile private var stopping = false

    private lateinit var ruleStorage: RuleStorage
    private lateinit var actionConfigStorage: ActionConfigStorageInterface
    private lateinit var connectorConfigStorage: ConnectorConfigStorage
    private lateinit var pipeline: RuleEnginePipeline
    private lateinit var topicFilterTree: RuleTopicFilterTree
    private lateinit var actionExecutor: ActionExecutor
    private lateinit var camelContext: org.apache.camel.CamelContext
    private lateinit var executionTracker: RuleExecutionTracker
    private lateinit var runtimeConfigs: RuleRuntimeConfigSync
    private lateinit var inputEvents: RuleEngineEventPublisher
    private var configSyncJob: Job? = null

    override suspend fun start() {
        if (!runtimeOwner.compareAndSet(null, this)) {
            coroutineContext.job.cancel()
            throw IllegalStateException("Only one rule engine runtime may own the global factories")
        }
        logger.info("Starting RuleEngineVerticle...")
        requestJob = SupervisorJob(coroutineContext.job)
        try {
            startRuntime()
        } catch (failure: Exception) {
            val cleanup = runCatching { stop() }.exceptionOrNull()
            coroutineContext.job.cancel()
            if (cleanup != null) {
                throw IllegalStateException("Failed to start rule engine deployment", failure).apply {
                    addSuppressed(cleanup)
                }
            }
            throw failure
        }
    }

    private suspend fun startRuntime() {
        // 阻塞初始化操作移到 worker 线程，避免阻塞事件循环
        // Vert.x 5.x 的 worker verticle 的 start() 仍在事件循环线程执行
        withContext(NonCancellable) {
            awaitBlockingUnordered {
                // 1. 初始化 Camel 上下文（供 Connector 内部使用）
                setupCamelContext()

                // 2. 初始化存储和组件
                ruleStorage = Application.storageManager.ruleStorage
                actionConfigStorage = Application.storageManager.actionConfigStorage
                connectorConfigStorage = Application.storageManager.connectorConfigStorage
                topicFilterTree = RuleTopicFilterTree(Application.storageManager)
                actionExecutor = ActionExecutor(SerialExecutionStrategy.INSTANCE)
                executionTracker = RuleExecutionTracker()

                // 3. 三列表先完整读取，再按依赖顺序恢复运行态。
                runtimeConfigs = RuleRuntimeConfigSync(camelContext, topicFilterTree, executionTracker)
                runtimeConfigs.apply(connectorConfigStorage.getAllConnectorConfigs(),
                    actionConfigStorage.getAllActionConfigs(), ruleStorage.getAllEnabledRules())
            }
        }

        // 4. 构建处理管道
        pipeline = RuleEnginePipeline(
            ruleFactory = RuleFactory,
            actionFactory = ActionFactory,
            actionExecutor = actionExecutor,
            topicFilterTree = topicFilterTree,
            actionConfigStorage = actionConfigStorage,
            executionTracker = executionTracker
        )

        // 5. 注册 EventBus 消费者
        setupEventBusConsumers()
        consumers.forEach { it.completion().coAwait() }

        inputEvents = RuleEngineEventPublisher(
            vertx.eventBus(),
            maxInFlight = Application.config.verticles.rules.maxInFlight,
            metrics = Application.metricsCollector
        )

        // 6. 注册运行态热同步 Cache Listener
        awaitStorageOperation { registerCacheListeners() }
        // CQ不带initial query：注册后校准首次快照的空窗，失败沿启动回滚。
        // 保留校准期间的失效信号，交由同一运行态的同步任务继续收敛。
        reloadConfigs()
        startConfigSynchronization()

        logger.info("RuleEngineVerticle started successfully")
    }

    /**
     * 初始化 Camel 上下文（供 Connector 内部使用）
     */
    private fun setupCamelContext() {
        camelContext = DefaultCamelContext()
        val vertxComponent = VertxComponent()
        vertxComponent.vertx = vertx
        camelContext.addComponent("vertx-eventbus", vertxComponent)
        camelContext.start()
        logger.info("Camel context started for Connector usage")
    }

    /**
     * Config CRUD is handled by one rule-engine instance, but every node must
     * apply the change because rule events are processed locally on each node.
     * Preserve unchanged instances while applying the latest shared configuration.
     */
    private suspend fun reloadConfigs() {
        awaitStorageOperation {
            val connectors = connectorConfigStorage.getAllConnectorConfigs()
            val actions = actionConfigStorage.getAllActionConfigs()
            val rules = ruleStorage.getAllEnabledRules()
            if (!stopping) runtimeConfigs.apply(connectors, actions, rules, inputEvents::publishForProcessing)
        }
        logger.debug("Synchronized rule engine configuration from storage")
    }

    /** 原生CQ及EventBus只合并失效信号；一个运行态子任务负责准入、重试与排空。 */
    private fun startConfigSynchronization() {
        configSyncJob = launch(requestJob) {
            for (ignored in configChanges) {
                do {
                    if (stopping) return@launch
                    val applied = try {
                        reloadConfigs()
                        true
                    } catch (failure: CancellationException) {
                        throw failure
                    } catch (failure: Exception) {
                        logger.warn("Configuration synchronization failed; retrying", failure)
                        delay(CONFIG_SYNC_RETRY_DELAY_MS)
                        false
                    }
                } while (!applied || configChanges.tryReceive().isSuccess)
            }
        }
    }

    private fun requestConfigSynchronization() {
        if (!stopping) configChanges.trySend(Unit)
    }

    private fun notifyConfigChanged() {
        vertx.eventBus().publish(CONFIG_RELOAD_ADDRESS, JsonObject())
    }

    private fun registerCacheListeners() {
        val handler = object : CacheEventHandler {
            override fun handleCreated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = requestConfigSynchronization()
            override fun handleUpdated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = requestConfigSynchronization()
            override fun handleRemoved(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = requestConfigSynchronization()
        }
        for (cacheName in listOf(CacheName.RULES, CacheName.ACTION_CONFIGS, CacheName.CONNECTOR_CONFIGS)) {
            cacheListeners += Application.storageManager.registerAsyncListener(cacheName, handler)
        }
        logger.info("Registered rule/action/connector cache listeners")
    }

    /**
     * 注册 EventBus 消费者 — 规则引擎的所有入口
     */
    private fun consume(address: String, handler: suspend (Message<JsonObject>) -> Unit) {
        consumers += vertx.eventBus().coConsumer<JsonObject>(address, requestJob) { message ->
            if (stopping) {
                if (message.replyAddress() != null) message.fail(503, "Rule engine is stopping")
            } else {
                handler(message)
            }
        }
    }

    private fun setupEventBusConsumers() {
        // ==================== 集群配置同步 ====================
        consumers += vertx.eventBus().consumer<JsonObject>(CONFIG_RELOAD_ADDRESS) {
            requestConfigSynchronization()
        }

        // ==================== 核心入口：MQTT 事件处理 ====================
        consume(EventBusAddress.RULE_ENGINE_EVENT) { message ->
            try {
                if (logger.isDebugEnabled) {
                    val body = message.body()
                    logger.debug(
                        "Received rule engine event: type={}, client={}",
                        body?.getString("eventType"),
                        body?.getString("clientid")
                    )
                }
                val event = deserializeMqttEvent(message.body())
                pipeline.process(event, vertx.eventBus())
                if (message.replyAddress() != null) {
                    message.reply("processed")
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val total = eventFailureCount.incrementAndGet()
                if (total == 1L || total % 10_000L == 0L) {
                    logger.error("Failed to process MQTT event (total failures: {})", total, e)
                } else if (logger.isDebugEnabled) {
                    logger.debug("Failed to process MQTT event: {}", e.message)
                }
                if (message.replyAddress() != null) {
                    message.fail(500, e.message)
                }
            }
        }

        // ==================== 规则 CRUD ====================
        consume("rule.engine.rule.create") { message ->
            try {
                val ruleConfig = deserializeRuleConfig(message.body())
                val success = awaitStorageOperation { ruleStorage.saveRule(ruleConfig) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to create rule", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.rule.update") { message ->
            try {
                val ruleId = message.body().getString("ruleId")
                val ruleConfig = deserializeRuleConfig(message.body().getJsonObject("rule"))
                val success = awaitStorageOperation { ruleStorage.updateRule(ruleId, ruleConfig) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to update rule", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.rule.delete") { message ->
            try {
                val ruleId = message.body().getString("ruleId")
                val success = awaitStorageOperation { ruleStorage.deleteRule(ruleId) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to delete rule", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.rule.get") { message ->
            try {
                val ruleId = message.body().getString("ruleId")
                val ruleConfig = awaitStorageOperation { ruleStorage.getRule(ruleId) }
                if (ruleConfig != null) {
                    message.reply(serializeRuleConfig(ruleConfig))
                } else {
                    message.fail(404, "Rule not found: $ruleId")
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to get rule", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.rule.list") { message ->
            try {
                val rules = awaitStorageOperation { ruleStorage.getAllRules() }
                val jsonArray = JsonArray(rules.map { serializeRuleConfig(it).map })
                message.reply(JsonObject().put("rules", jsonArray))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to list rules", e)
                message.fail(500, e.message)
            }
        }

        // ==================== 规则启停 ====================
        consume("rule.engine.rule.enable") { message ->
            try {
                val ruleId = message.body().getString("ruleId")
                val success = awaitStorageOperation { ruleStorage.enableRule(ruleId) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to enable rule", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.rule.disable") { message ->
            try {
                val ruleId = message.body().getString("ruleId")
                val success = awaitStorageOperation { ruleStorage.disableRule(ruleId) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to disable rule", e)
                message.fail(500, e.message)
            }
        }

        // ==================== 连接器管理 ====================
        setupConnectorConsumers()

        // ==================== Action 配置管理 ====================
        setupActionConsumers()

        // ==================== 消息转换重发布 ====================
        setupTransformConsumer()
    }

    /**
     * 注册连接器管理消费者
     */
    private fun setupConnectorConsumers() {
        consume("rule.engine.connector.create") { message ->
            try {
                val config = deserializeConnectorConfig(message.body())
                // 持久化 Connector 配置
                val success = awaitStorageOperation { connectorConfigStorage.saveConnectorConfig(config) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to create connector", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.connector.delete") { message ->
            try {
                val connectorId = message.body().getString("connectorId")
                val success = awaitStorageOperation { connectorConfigStorage.deleteConnectorConfig(connectorId) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to delete connector", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.connector.list") { message ->
            try {
                val configs = awaitStorageOperation { connectorConfigStorage.getAllConnectorConfigs() }
                val jsonArray = JsonArray(configs.map { serializeConnectorConfig(it).map })
                message.reply(JsonObject().put("connectors", jsonArray))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to list connector configs", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.connector.test") { message ->
            try {
                val connectorId = message.body().getString("connectorId")
                val connector = ConnectorFactory.get(connectorId)
                    ?: awaitStorageOperation { connectorConfigStorage.getConnectorConfig(connectorId) }?.let { config ->
                        ConnectorFactory.create(config, camelContext)
                            .onSuccess { it.registerToCamelRegistry() }
                            .getOrNull()
                    }
                if (connector != null) {
                    val result = if (connector.type.isRuleInput ||
                        connector.type == ConnectorType.KAFKA_PRODUCER || connector.type == ConnectorType.MQTT_FORWARD
                    ) {
                        awaitBlockingUnordered { connector.testConnection() }
                    } else {
                        connector.testConnection()
                    }
                    message.reply(JsonObject()
                        .put("success", result.success)
                        .put("message", result.message)
                        .put("costTime", result.costTime)
                    )
                } else {
                    message.fail(404, "Connector not found: $connectorId")
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to test connector", e)
                message.fail(500, e.message)
            }
        }
    }

    /**
     * 注册 Action 配置管理消费者
     */
    private fun setupActionConsumers() {
        consume("rule.engine.action.create") { message ->
            try {
                val body = message.body()
                if (body.getValue("retry") != null) {
                    message.fail(400, "Automatic action retries are unavailable")
                    return@consume
                }
                val actionConfig = deserializeActionConfig(body)
                val success = awaitStorageOperation { actionConfigStorage.saveActionConfig(actionConfig) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to create action config", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.action.delete") { message ->
            try {
                val actionId = message.body().getString("actionId")
                val success = awaitStorageOperation { actionConfigStorage.deleteActionConfig(actionId) }
                if (success) notifyConfigChanged()
                message.reply(JsonObject().put("success", success))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to delete action config", e)
                message.fail(500, e.message)
            }
        }

        consume("rule.engine.action.list") { message ->
            try {
                val configs = awaitStorageOperation { actionConfigStorage.getAllActionConfigs() }
                val jsonArray = JsonArray(configs.map { serializeActionConfig(it).map })
                message.reply(JsonObject().put("actions", jsonArray))
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Failed to list action configs", e)
                message.fail(500, e.message)
            }
        }
    }

    /**
     * 注册消息转换重发布消费者
     *
     * MessageTransformAction 将转换后的消息发布到 EventBus "message.transform" 地址，
     * 本 consumer 将其重新注入消息分发流程（通过 RemoteDistributionVerticle），
     * 使转换后的消息能到达订阅了目标 topic 的 MQTT 客户端。
     *
     * 注意：消息直接走分发流程，不经过规则引擎 pipeline，避免无限循环。
     */
    private fun setupTransformConsumer() {
        consume("message.transform") { message ->
            try {
                val body = message.body()
                val clientId = body.getString("clientId") ?: "transform"
                val publishMsgJson = body.getJsonObject("publishMessage")
                if (publishMsgJson == null) {
                    logger.warn("Transform message missing publishMessage field, ignoring")
                    return@consume
                }

                val topicName = publishMsgJson.getString("topicName") ?: ""
                val qosLevel = publishMsgJson.getInteger("qosLevel", 0)
                val isDup = publishMsgJson.getBoolean("isDup", false)
                val isRetain = publishMsgJson.getBoolean("isRetain", false)
                val messageId = publishMsgJson.getInteger("messageId", 0)
                val payload = publishMsgJson.getBinary("payload") ?: ByteArray(0)

                // 构建 MqttPublishMessageImpl
                val mqttMessage = io.vertx.mqtt.messages.impl.MqttPublishMessageImpl(
                    messageId,
                    io.netty.handler.codec.mqtt.MqttQoS.valueOf(qosLevel),
                    isDup,
                    isRetain,
                    topicName,
                    io.vertx.core.buffer.Buffer.buffer(payload),
                    io.netty.handler.codec.mqtt.MqttProperties.NO_PROPERTIES
                )

                if (!Application.isCluster) {
                    Application.clientManager.acceptMessageLocally(Application.subTreeManager, clientId, topicName, mqttMessage)
                } else {
                    // 构建 TransmissiblePublishMessage 并发送到本地分发
                    val transMsg = com.wind.taiyi.codec.TransmissiblePublishMessage(
                        clientId = clientId,
                        nodeId = Application.nodeId,
                        actualTopic = topicName,
                        timestamp = System.currentTimeMillis(),
                        message = mqttMessage,
                        // 与接入路径一致：分配节点内唯一序号，保证跨节点去重 key 唯一
                        sequence = com.wind.taiyi.codec.TransmissiblePublishMessage.nextSequence()
                    )

                    vertx.eventBus().send(
                        com.wind.taiyi.common.EventBusAddress.distributeMessageAddr("local"),
                        transMsg,
                        io.vertx.core.eventbus.DeliveryOptions().setLocalOnly(true)
                    )
                }

                logger.debug("Transformed message republished to topic: $topicName")
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (e: Exception) {
                logger.error("Failed to republish transformed message", e)
            }
        }
    }

    // ==================== 序列化/反序列化工具方法 ====================

    internal fun deserializeMqttEvent(json: JsonObject): MqttEvent {
        val eventType = json.getString("eventType")
        return when (eventType) {
            "message.publish" -> MqttPublishEvent(
                clientid = json.getString("clientid"),
                topic = json.getString("topic"),
                qos = json.getInteger("qos", 0),
                retain = json.getBoolean("retain", false),
                payloadBytes = runCatching { json.getBinary("payload") }.getOrNull()
                    ?: json.getString("payload")?.toByteArray()
                    ?: ByteArray(0),
                node = json.getString("node", Application.nodeId),
                timestamp = json.getLong("timestamp", System.currentTimeMillis())
            )
            "message.receive" -> MessageReceiveEvent(
                clientid = json.getString("clientid"),
                topic = json.getString("topic"),
                payload = json.getString("payload"),
                node = json.getString("node", Application.nodeId),
                timestamp = json.getLong("timestamp", System.currentTimeMillis())
            )
            "client.connected" -> MqttConnectedEvent(
                clientid = json.getString("clientid"),
                node = json.getString("node", Application.nodeId),
                timestamp = json.getLong("timestamp", System.currentTimeMillis())
            )
            "client.disconnected" -> MqttDisconnectedEvent(
                clientid = json.getString("clientid"),
                node = json.getString("node", Application.nodeId),
                timestamp = json.getLong("timestamp", System.currentTimeMillis())
            )
            "session.subscribed" -> MqttSubscribeEvent(
                clientid = json.getString("clientid"),
                topic_filter = json.getString("topic_filter"),
                qos = json.getInteger("qos", 0),
                node = json.getString("node", Application.nodeId),
                timestamp = json.getLong("timestamp", System.currentTimeMillis())
            )
            "session.unsubscribed" -> MqttUnsubscribeEvent(
                clientid = json.getString("clientid"),
                topic_filter = json.getString("topic_filter"),
                node = json.getString("node", Application.nodeId),
                timestamp = json.getLong("timestamp", System.currentTimeMillis())
            )
            else -> throw IllegalArgumentException("Unknown event type: $eventType")
        }
    }

    private fun deserializeRuleConfig(json: JsonObject): RuleConfig {
        return RuleConfig(
            ruleId = json.getString("ruleId"),
            name = json.getString("name"),
            script = json.getString("script"),
            actionIds = json.getJsonArray("actionIds")?.list?.map { it.toString() } ?: emptyList(),
            topicFilter = json.getString("topicFilter", "#"),
            eventType = EventType.valueOf(json.getString("eventType", "MESSAGE_PUBLISH")),
            conditionType = RuleConditionType.valueOf(json.getString("conditionType", "SQL")),
            enabled = json.getBoolean("enabled", true),
            priority = json.getInteger("priority", 0),
            description = json.getString("description")
        )
    }

    private fun serializeRuleConfig(ruleConfig: RuleConfig): JsonObject {
        return JsonObject()
            .put("ruleId", ruleConfig.ruleId)
            .put("name", ruleConfig.name)
            .put("script", ruleConfig.script)
            .put("actionIds", JsonArray(ruleConfig.actionIds))
            .put("topicFilter", ruleConfig.topicFilter)
            .put("eventType", ruleConfig.eventType.name)
            .put("conditionType", ruleConfig.conditionType.name)
            .put("enabled", ruleConfig.enabled)
            .put("priority", ruleConfig.priority)
            .put("description", ruleConfig.description)
    }

    private fun deserializeConnectorConfig(json: JsonObject): ConnectorConfig {
        val configParams = mutableMapOf<String, String>()
        // Support both "config" (new API) and "configParams" (legacy)
        val configSource = json.getJsonObject("config") ?: json.getJsonObject("configParams") ?: JsonObject()
        configSource.forEach { (key, value) ->
            configParams[key] = value.toString()
        }
        return ConnectorConfig(
            id = json.getString("id") ?: throw IllegalArgumentException("Connector id is required"),
            name = json.getString("name") ?: throw IllegalArgumentException("Connector name is required"),
            type = ConnectorType.valueOf(json.getString("type") ?: throw IllegalArgumentException("Connector type is required")),
            configParams = configParams
        )
    }

    private fun deserializeActionConfig(json: JsonObject): ActionConfig {
        val actionParams = mutableMapOf<String, String>()
        // Support both "config" (new API) and "actionParams" (legacy)
        val configSource = json.getJsonObject("config") ?: json.getJsonObject("actionParams") ?: JsonObject()
        configSource.forEach { (key, value) ->
            actionParams[key] = value.toString()
        }
        return ActionConfig(
            id = json.getString("id") ?: throw IllegalArgumentException("Action id is required"),
            name = json.getString("name") ?: throw IllegalArgumentException("Action name is required"),
            type = ActionType.valueOf(json.getString("type") ?: throw IllegalArgumentException("Action type is required")),
            connectorId = json.getString("connectorId") ?: throw IllegalArgumentException("Connector id is required"),
            actionParams = actionParams,
            executionMode = ExecutionMode.valueOf(json.getString("executionMode", "SEQUENTIAL")),
            enabled = json.getBoolean("enabled", true)
        )
    }

    private fun serializeConnectorConfig(config: ConnectorConfig): JsonObject {
        return JsonObject()
            .put("id", config.id)
            .put("name", config.name)
            .put("type", config.type.name)
            .put("configParams", JsonObject(config.configParams))
    }

    private fun serializeActionConfig(config: ActionConfig): JsonObject {
        return JsonObject()
            .put("id", config.id)
            .put("name", config.name)
            .put("type", config.type.name)
            .put("connectorId", config.connectorId)
            .put("actionParams", JsonObject(config.actionParams))
            .put("retrySupported", false)
            .put("executionMode", config.executionMode.name)
            .put("enabled", config.enabled)
    }

    override suspend fun stop() {
        // Failed duplicate deployments must never clean another owner's globals.
        if (runtimeOwner.get() !== this) return
        try {
            stopRuntime()
        } finally {
            runtimeOwner.compareAndSet(this, null)
        }
    }

    private suspend fun stopRuntime() {
        logger.info("Stopping RuleEngineVerticle...")
        val hasRuleInputs = ConnectorFactory.getAll().any { it is RuleInputConnector }
        if (!hasRuleInputs) stopping = true
        configChanges.cancel()
        withContext(NonCancellable) {
            val failures = mutableListOf<Throwable>()
            if (hasRuleInputs) {
                // Keep the local rule consumer available while external input routes stop.
                configSyncJob?.cancelAndJoin()
                awaitBlockingUnordered(waitForCapacity = true) {
                    ConnectorFactory.getAll().filterIsInstance<RuleInputConnector>().forEach { input ->
                        runCatching { input.stopRuleInput() }.onFailure { failures.add(it) }
                    }
                }
            }
            if (::inputEvents.isInitialized) {
                runCatching { inputEvents.close().coAwait() }.onFailure { failures.add(it) }
            }
            stopping = true
            consumers.forEach { consumer ->
                runCatching { consumer.unregister().coAwait() }.onFailure { failures.add(it) }
            }
            consumers.clear()
            awaitBlockingUnordered(waitForCapacity = true) {
                cacheListeners.asReversed().forEach { listener ->
                    runCatching { listener.close() }.onFailure { failures.add(it) }
                }
                cacheListeners.clear()
            }
            if (::requestJob.isInitialized) requestJob.cancelAndJoin()
            awaitBlockingUnordered(waitForCapacity = true) {
                listOf<() -> Unit>(
                    { RuleFactory.cleanupAll() },
                    { ActionFactory.cleanupAll() },
                    { ConnectorFactory.cleanupAll() },
                    { if (::camelContext.isInitialized) camelContext.stop() }
                ).forEach { cleanup ->
                    runCatching(cleanup).onFailure { failures.add(it) }
                }
            }
            if (failures.isNotEmpty()) {
                throw IllegalStateException("Failed to stop rule engine deployment", failures.first()).apply {
                    failures.drop(1).forEach { addSuppressed(it) }
                }
            }
        }
        logger.info("RuleEngineVerticle stopped successfully")
    }
}
