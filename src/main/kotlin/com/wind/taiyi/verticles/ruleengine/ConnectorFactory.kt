package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.connector.consumer.KafkaConnector as KafkaConsumerConnector
import com.wind.taiyi.verticles.ruleengine.connector.consumer.NatsConnector as NatsConsumerConnector
import com.wind.taiyi.verticles.ruleengine.connector.consumer.PulsarConnector as PulsarConsumerConnector
import com.wind.taiyi.verticles.ruleengine.connector.consumer.RabbitMQConnector as RabbitMQConsumerConnector
import com.wind.taiyi.verticles.ruleengine.connector.consumer.RocketMQConnector as RocketMQConsumerConnector
import com.wind.taiyi.verticles.ruleengine.connector.producer.*
import org.apache.camel.CamelContext
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap

data class ConnectorHealthSummary(
    val active: Int,
    val healthy: Int,
    val unhealthy: Int
)

// 连接器工厂：根据配置创建对应数据源实例，无需感知具体实现
object ConnectorFactory {
    private val logger = LoggerFactory.getLogger(ConnectorFactory::class.java)
    private val activeConnectors = ConcurrentHashMap<String, Connector>()
    private val connectorHealth = ConcurrentHashMap<String, Boolean>()

    private val connectorMap = ConcurrentHashMap<ConnectorType, (ConnectorConfig, CamelContext) -> Connector>(mapOf(
        ConnectorType.MYSQL to { config, context -> MysqlConnector(config, context) },
        ConnectorType.POSTGRESQL to { config, context -> PostgreSqlConnector(config, context) },
        ConnectorType.KAFKA_PRODUCER to { config, context -> KafkaConnector(config, context) },
        ConnectorType.REDIS to { config, context -> RedisConnector(config, context) },
        ConnectorType.HTTP to { config, context -> HttpConnector(config, context) },
        ConnectorType.MQTT_FORWARD to { config, context -> MqttConnector(config, context) },
        ConnectorType.COAP to { config, context -> CoAPConnector(config, context) },
        ConnectorType.ROCKETMQ to { config, context -> RocketMQConnector(config, context) },
        ConnectorType.RABBITMQ to { config, context -> RabbitMQConnector(config, context) },
        ConnectorType.PULSAR to { config, context -> PulsarConnector(config, context) },
        ConnectorType.NATS to { config, context -> NatsConnector(config, context) },
        ConnectorType.INFLUXDB2 to { config, context -> InfluxDB2Connector(config, context) },
        ConnectorType.MONGODB to { config, context -> MongoDBConnector(config, context) },
        ConnectorType.ELASTICSEARCH to { config, context -> ElasticsearchConnector(config, context) },
        ConnectorType.PROMETHEUS to { config, context -> PrometheusConnector(config, context) },

        ConnectorType.KAFKA_CONSUMER to { config, context -> KafkaConsumerConnector(config, context) },
        ConnectorType.RABBITMQ_CONSUMER to { config, context -> RabbitMQConsumerConnector(config, context) },
        ConnectorType.PULSAR_CONSUMER to { config, context -> PulsarConsumerConnector(config, context) },
        ConnectorType.NATS_CONSUMER to { config, context -> NatsConsumerConnector(config, context) },
        ConnectorType.ROCKETMQ_CONSUMER to { config, context -> RocketMQConsumerConnector(config, context) }
    ))

    // 根据配置创建连接器实例
    fun create(config: ConnectorConfig, camelContext: CamelContext): Result<Connector> {
        return runCatching {
            // 获取连接器创建器（不支持的类型直接抛异常）
            val creator = connectorMap[config.type]
                ?: throw IllegalArgumentException("Unsupported ConnectorType: ${config.type}")
            // computeIfAbsent ensures concurrent create calls publish only one connector instance.
            activeConnectors.computeIfAbsent(config.id) {
                creator(config, camelContext).also {
                    connectorHealth[config.id] = true
                }
            }
        }
    }

    // 注册新连接器（支持动态扩展）
    fun register(type: ConnectorType, creator: (ConnectorConfig, CamelContext) -> Connector) {
        connectorMap[type] = creator
    }

    fun get(connectorId: String): Connector? {
        return activeConnectors[connectorId]
    }

    internal fun getAll(): List<Connector> = activeConnectors.values.toList()

    fun recordSuccess(connectorId: String) {
        if (activeConnectors.containsKey(connectorId)) {
            connectorHealth[connectorId] = true
        }
    }

    fun recordFailure(connectorId: String) {
        if (activeConnectors.containsKey(connectorId)) {
            connectorHealth[connectorId] = false
        }
    }

    fun healthSummary(): ConnectorHealthSummary {
        val ids = activeConnectors.keys.toList()
        var healthy = 0
        var unhealthy = 0
        for (id in ids) {
            if (connectorHealth[id] == false) unhealthy++ else healthy++
        }
        return ConnectorHealthSummary(active = ids.size, healthy = healthy, unhealthy = unhealthy)
    }

    internal fun detach(connectorId: String): Connector? {
        connectorHealth.remove(connectorId)
        return activeConnectors.remove(connectorId)
    }

    fun remove(connectorId: String) {
        connectorHealth.remove(connectorId)
        activeConnectors.remove(connectorId)?.let { connector ->
            runCatching { connector.cleanup() }
                .onFailure { logger.warn("Failed to cleanup connector: $connectorId", it) }
        }
    }

    fun cleanupAll() {
        val connectors = activeConnectors.keys.mapNotNull { connectorId ->
            connectorHealth.remove(connectorId)
            activeConnectors.remove(connectorId)?.let { connectorId to it }
        }
        val failures = mutableListOf<Throwable>()
        connectors.forEach { (connectorId, connector) ->
            runCatching { connector.cleanup() }
                .onFailure {
                    logger.warn("Failed to cleanup connector during cleanupAll: $connectorId", it)
                    failures.add(it)
                }
        }
        activeConnectors.clear()
        connectorHealth.clear()
        if (failures.isNotEmpty()) {
            throw IllegalStateException("Failed to clean rule engine connectors", failures.first()).apply {
                failures.drop(1).forEach { addSuppressed(it) }
            }
        }
    }

}
