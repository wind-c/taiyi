package com.wind.taiyi.config

import com.wind.taiyi.common.MqttDefaults
import io.vertx.core.json.JsonObject
import java.net.URI
import java.net.URISyntaxException

/**
 * MQTT协议配置
 */
data class MqttServerConfig(
    val tcp: TcpConfig,
    val websocket: WebSocketConfig,
    val maxMessageSize: Int,
    /** Deprecated compatibility field; keep-alive is negotiated in CONNECT and enforced by Vert.x. */
    val keepAliveTimeout: Int,
    val maxClientIdLength: Int,
    val allowAnonymous: Boolean,
    val checkAuthorization: Boolean,
    val maxConnections: Int,
    val connectionTimeout: Int,
    val maxTopicAlias: Int,
    val maxReceivePending: Int,
    val subscriptionQuota: Int,
    val rateLimit: RateLimitConfig
) {
    companion object {
        fun fromJson(json: JsonObject): MqttServerConfig {
            return MqttServerConfig(
                tcp = TcpConfig.fromJson(json.getJsonObject("tcp", JsonObject())),
                websocket = WebSocketConfig.fromJson(json.getJsonObject("websocket", JsonObject())),
                maxMessageSize = json.getInteger("maxMessageSize", MqttDefaults.MAX_MESSAGE_SIZE),
                keepAliveTimeout = json.getInteger("keepAliveTimeout", MqttDefaults.KEEP_ALIVE_TIMEOUT),
                maxClientIdLength = json.getInteger("maxClientIdLength", MqttDefaults.MAX_CLIENT_ID_LENGTH),
                allowAnonymous = json.getBoolean("allowAnonymous", true),
                checkAuthorization = json.getBoolean("checkAuthorization", false),
                maxConnections = json.getInteger("maxConnections", 1000000),
                connectionTimeout = json.getInteger("connectionTimeout", MqttDefaults.CONNECTION_TIMEOUT),
                maxTopicAlias = json.getInteger("maxTopicAlias", MqttDefaults.MAX_TOPIC_ALIAS),
                maxReceivePending = json.getInteger("maxReceivePending", MqttDefaults.RECEIVE_MAXIMUM),
                subscriptionQuota = json.getInteger("subscriptionQuota", MqttDefaults.SUBSCRIPTION_QUOTA),
                rateLimit = RateLimitConfig.fromJson(json.getJsonObject("rateLimit", JsonObject()))
            )
        }
    }
}

/**
 * TCP配置
 */
data class TcpConfig(
    val host: String,
    val port: Int,
    val ssl: SslConfig,
    /**
     * TCP 接收缓冲区（字节）。-1 表示使用操作系统默认值。
     * 调大可减少高并发小包场景下的 TCP 窗口调整开销。
     */
    val receiveBufferSize: Int = MqttDefaults.TCP_RECEIVE_BUFFER_SIZE,
    /**
     * TCP 发送缓冲区（字节）。-1 表示使用操作系统默认值。
     */
    val sendBufferSize: Int = MqttDefaults.TCP_SEND_BUFFER_SIZE
) {
    companion object {
        fun fromJson(json: JsonObject): TcpConfig {
            return TcpConfig(
                host = json.getString("host", "0.0.0.0"),
                port = json.getInteger("port", 1883),
                ssl = SslConfig.fromJson(json.getJsonObject("ssl", JsonObject())),
                receiveBufferSize = json.getInteger(
                    "receiveBufferSize", MqttDefaults.TCP_RECEIVE_BUFFER_SIZE
                ),
                sendBufferSize = json.getInteger(
                    "sendBufferSize", MqttDefaults.TCP_SEND_BUFFER_SIZE
                )
            )
        }
    }
}

/**
 * WebSocket配置
 */
data class WebSocketConfig(
    val host: String,
    val port: Int,
    val path: String,
    val ssl: SslConfig
) {
    internal fun validationErrors(): List<String> {
        val uri = try {
            URI(path)
        } catch (_: URISyntaxException) {
            null
        }
        val valid = path.startsWith('/') && path.all { it.code in 0x21..0x7E } &&
            uri != null && uri.rawPath == path && uri.rawAuthority == null &&
            uri.rawQuery == null && uri.rawFragment == null
        return if (valid) emptyList() else listOf(
            "mqtt.websocket.path must be an ASCII raw URI path starting with '/' without authority, query or fragment"
        )
    }

    companion object {
        fun fromJson(json: JsonObject): WebSocketConfig {
            return WebSocketConfig(
                host = json.getString("host", "0.0.0.0"),
                port = json.getInteger("port", 8883),
                path = json.getString("path", "/mqtt"),
                ssl = SslConfig.fromJson(json.getJsonObject("ssl", JsonObject()))
            )
        }
    }
}

/**
 * 带启用开关的限流配置
 * @param enabled 是否启用限流（默认true）
 * @param maxMessagesPerSecond 每秒最大核心事件数（仅当enabled=true时生效）
 * @param rejectThreshold 连续拒绝阈值（仅当enabled=true时生效）
 */
data class RateLimitConfig(
    val enabled: Boolean,
    val maxMessagesPerSecond: Int,
    val rejectThreshold: Int
) {
    companion object {
        fun fromJson(json: JsonObject): RateLimitConfig {
            return RateLimitConfig(
                enabled = json.getBoolean("enabled", false),
                maxMessagesPerSecond = json.getInteger("maxMessagesPerSecond", 100),
                rejectThreshold = json.getInteger("rejectThreshold", 3)
            )
        }
    }
}
