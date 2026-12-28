package com.wind.taiyi.verticles.ruleengine.connector

import com.wind.taiyi.verticles.ruleengine.BaseConfig
import io.vertx.core.Future
import io.vertx.core.json.JsonObject
import org.apache.camel.CamelContext
import org.apache.camel.Endpoint
import org.apache.camel.ProducerTemplate

// 数据源类型枚举
enum class ConnectorType {
    MONGODB, MYSQL, POSTGRESQL, KAFKA_PRODUCER, REDIS,
    HTTP, MQTT_FORWARD, COAP, ROCKETMQ, RABBITMQ, PULSAR,
    NATS, INFLUXDB2, ELASTICSEARCH, PROMETHEUS,

    KAFKA_CONSUMER, RABBITMQ_CONSUMER, ROCKETMQ_CONSUMER,
    PULSAR_CONSUMER, NATS_CONSUMER;

    val isRuleInput: Boolean
        get() = when (this) {
            KAFKA_CONSUMER, NATS_CONSUMER, RABBITMQ_CONSUMER, PULSAR_CONSUMER, ROCKETMQ_CONSUMER -> true
            else -> false
        }
}

interface RuleInputConnector : Connector {
    fun startRuleInput(accept: (JsonObject) -> Future<Void>)
    fun stopRuleInput()
}

// 连接测试结果封装类
data class ConnectionTestResult(
    val success: Boolean,          // 是否连接成功
    val message: String,           // 提示信息（成功/失败原因）
    val costTime: Long = 0,        // 连接耗时（毫秒）
    val error: Exception? = null   // 失败时的异常
)

// 数据源配置：可视化界面配置的参数，继承基类
class ConnectorConfig(
    id: String,
    name: String,
    val type: ConnectorType,
    val configParams: Map<String, String>  // 动态配置参数（如 MySQL 的 url/username）
) : BaseConfig(id, name)

/**
 * 数据源核心接口（增强Camel集成能力）
 */
interface Connector {
    val type: ConnectorType
    val config: ConnectorConfig
    val camelContext: CamelContext // 注入Camel上下文（替代内部新建）

    /**
     * 获取Camel Endpoint URI
     */
    fun getCamelEndpointUri(): String

    /**
     * 将通用消息转换为连接器特定的数据格式
     */
    fun transformMessage(message: Any): Any

    /**
     * 构建需要写入 Exchange Header 的参数。
     *
     * 某些 Camel 组件（如 redis）从 Exchange Header 而非 Body 读取参数，
     * 默认实现返回空 Map（Body 语义足够的组件无需覆写）。
     */
    fun buildHeaders(message: Any): Map<String, Any> = emptyMap()

    /**
     * 获取Camel注册表中的数据源引用名
     */
    fun toDataSourceRef(): String

    /**
     * 注册当前数据源到Camel注册表
     */
    fun registerToCamelRegistry()

    /**
     * 测试连接
     */
    fun testConnection(): ConnectionTestResult

    /**
     * 通用Camel连接测试逻辑（所有数据源复用）
     */
    fun testCamelConnection(): ConnectionTestResult {
        val startTime = System.currentTimeMillis()
        var producerTemplate: ProducerTemplate? = null

        return try {
            // 1. 注册数据源到Camel注册表
            registerToCamelRegistry()

            // 2. 启动Camel上下文（若未启动）
            if (!camelContext.isStarted) {
                camelContext.start()
            }

            // 3. 构建Endpoint并测试连接
            val endpointUri = getCamelEndpointUri()
            val endpoint: Endpoint = camelContext.getEndpoint(endpointUri)
                ?: throw IllegalArgumentException("无法解析Camel Endpoint：$endpointUri")

            // 4. 创建ProducerTemplate
            producerTemplate = camelContext.createProducerTemplate()

            // 5. 发送测试请求（轻量验证）
            val testPayload = getTestPayload()
            producerTemplate.requestBody(endpoint, testPayload, String::class.java)

            // 6. 构建成功结果
            val cost = System.currentTimeMillis() - startTime
            ConnectionTestResult(
                success = true,
                message = "${type.name}连接测试成功，耗时${cost}ms",
                costTime = cost
            )
        } catch (e: Exception) {
            val cost = System.currentTimeMillis() - startTime
            ConnectionTestResult(
                success = false,
                message = "${type.name}连接测试失败：${e.message}",
                costTime = cost,
                error = e
            )
        } finally {
            // 统一资源释放
            producerTemplate?.stop()
            // 不关闭CamelContext（外部注入的上下文可能被其他组件使用）
        }
    }

    /**
     * 通用测试载荷（子类可重写）
     */
    fun getTestPayload(): Any = "SELECT 1" // 默认JDBC测试SQL，MQTT/Kafka可重写

    /**
     * 清理连接器占用的所有资源
     */
    fun cleanup() {
        // 移除Camel端点缓存，避免重建connector时引用旧资源
        runCatching { camelContext.removeEndpoints(getCamelEndpointUri()) }

        // 从注册表移除组件
        camelContext.registry.lookupByName(toDataSourceRef())?.let {
            camelContext.registry.unbind(toDataSourceRef())
        }
        // 移除组件
        camelContext.hasComponent(toDataSourceRef())?.let {
            camelContext.removeComponent(toDataSourceRef())
        }
    }
}
