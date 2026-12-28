package com.wind.taiyi.verticles.ruleengine.connector

import org.apache.camel.CamelContext
import org.apache.camel.builder.RouteBuilder
import io.vertx.core.json.JsonObject
import java.util.Base64

abstract class ConsumerConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {

    protected abstract fun getEventBusAddress(): String
    protected abstract fun fromDataSourceRef(): String

    // 缓存端点 URI
    private val sourceEndpointUri: String by lazy {
        getCamelEndpointUri()
    }

    private val eventBusEndpointUri: String by lazy {
        "vertx:${getEventBusAddress()}"
    }

    override fun toDataSourceRef(): String {
        return getEventBusAddress()
    }

    override fun registerToCamelRegistry() {
        // 注册 vertx 组件（如果尚未注册）
        if (camelContext.registry.lookupByName("vertx") == null) {
            val vertxComponent = org.apache.camel.component.vertx.VertxComponent()
            camelContext.registry.bind("vertx", vertxComponent)
        }
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "test-message"
    }

    // 启动消费路由
    fun startConsuming() {
        camelContext.addRoutes(object : RouteBuilder() {
            override fun configure() {
                from(sourceEndpointUri)
                    .routeId(config.id)
                    .process { exchange ->
                        val message = exchange.getIn()
//                        val originalMessageAsString = message.getBody(String::class.java)
                        val transformedMessage = transformMessage(message.body)
                        message.body = transformedMessage
                    }
                    .to(eventBusEndpointUri)
            }
        })
    }

    override fun cleanup() {
        super.cleanup()
        // 停止消费路由
        camelContext.routeController.stopRoute(config.id)
    }

    override fun transformMessage(message: Any): Any {
        return when (message) {
            // 已经是 JsonObject，直接返回
            is JsonObject -> message

            // Map 转换为 JsonObject
            is Map<*, *> -> {
                JsonObject(message as Map<String, Any?>)
            }

            // JSON 字符串转换为 JsonObject
            is String -> {
                try {
                    JsonObject(message)
                } catch (e: Exception) {
                    // 如果不是有效 JSON，包装为字符串字段
                    JsonObject().put("data", message)
                }
            }

            // byte[] 转换
            is ByteArray -> {
                try {
                    JsonObject(String(message, Charsets.UTF_8))
                } catch (e: Exception) {
                    // 包装为 base64
                    JsonObject().put("data", Base64.getEncoder().encodeToString(message))
                }
            }

            // 其他类型包装
            else -> {
                JsonObject().put("data", message.toString())
            }
        }
    }
}