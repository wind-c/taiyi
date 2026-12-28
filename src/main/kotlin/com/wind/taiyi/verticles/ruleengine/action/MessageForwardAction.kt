package com.wind.taiyi.verticles.ruleengine.action

import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory

// 消息转发动作：将 MQTT 消息处理后通过连接器转达到外部
class MessageForwardAction(
    override val config: ActionConfig,
    private val connector: Connector  // 由外部注入，动作不负责创建连接器
) : Action {
    override val type = ActionType.MESSAGE_FORWARD
    private val logger = LoggerFactory.getLogger(MessageForwardAction::class.java)

    // 缓存 ProducerTemplate，避免重复创建
    private val producerTemplate by lazy {
        connector.camelContext.createProducerTemplate()
    }

    override suspend fun <T> execute(context: RuleContext, previousResult: Result<T>?): Result<T> {
        // Camel 的 sendBody 是阻塞调用；切换到 IO 调度器，避免慢速下游占满规则引擎的 worker。
        return withContext(Dispatchers.IO) {
            runCatching {
                val endpointUri = connector.getCamelEndpointUri()
                val transformedMessage = connector.transformMessage(context.ruleMessage)
                // Do not log the full transformed payload: it may contain user data/secrets.
                logger.debug(
                    "MessageForwardAction executing: endpointUri={}, messageType={}",
                    endpointUri,
                    transformedMessage.javaClass.simpleName
                )

                // 部分 Camel 组件（如 redis）从 Exchange Header 读取参数，
                // 需要把连接器提供的 header 随消息一起发送。
                // 注意：header 基于原始消息构建，transformMessage 的结果可能已打散结构。
                val headers = connector.buildHeaders(context.ruleMessage)
                val rs = if (headers.isEmpty()) {
                    producerTemplate.sendBody(endpointUri, transformedMessage)
                } else {
                    producerTemplate.sendBodyAndHeaders(endpointUri, transformedMessage, headers)
                }
                ConnectorFactory.recordSuccess(connector.config.id)
                rs as T
            }.onFailure { e ->
                ConnectorFactory.recordFailure(connector.config.id)
                logger.error("MessageForwardAction failed: {}", e.message, e)
            }
        }
    }
}



