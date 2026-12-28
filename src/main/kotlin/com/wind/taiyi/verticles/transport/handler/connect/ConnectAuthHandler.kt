package com.wind.taiyi.verticles.transport.handler.connect

import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.utils.BlockingTaskRejectedException

/**
 * 连接认证处理器：负责检查客户端是否认证过
 */
class ConnectAuthHandler(
    private val authManager: AuthManager,
    private val mqttConfig: MqttServerConfig
) : StepHandler<ConnectMessage>() {

    override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
        val endpoint = context.message.endpoint
        val clientId = endpoint.clientIdentifier()
        val protocolVersion = endpoint.protocolVersion()
        debug(clientId, "Attempting to connect")
        // Check client ID
        authManager.checkClientId(clientId, protocolVersion)
            .takeIf { !it.first }
            ?.let { (_, code) ->
                endpoint.reject(code)
                context.message.rejected = true
                warn(clientId, "Rejected: $code")
                context.terminate()
                return
            }

        // Authenticate client
        if (!mqttConfig.allowAnonymous) {
            val authentication = try {
                authManager.authenticateUser(endpoint)
            } catch (_: BlockingTaskRejectedException) {
                val code = authManager.getServerUnavailableCode(protocolVersion)
                endpoint.reject(code)
                context.message.rejected = true
                warn(clientId, "Authentication capacity exhausted, return code $code")
                context.terminate()
                return
            }
            authentication
                .takeIf { !it.first }
                ?.let { (_, code) ->
                    endpoint.reject(code)
                    context.message.rejected = true
                    warn(clientId, "Authentication failed, return code $code")
                    context.terminate()
                    return
                }
        }

        debug(clientId,"Authentication approved")
        // 继续执行下一个处理器
        next()
    }
}
