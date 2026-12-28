package com.wind.taiyi.exception

import io.netty.handler.codec.mqtt.MqttConnectReturnCode

/**
 * Taiyi 基础异常类
 * 所有业务异常的父类，提供统一的错误码和消息格式
 */
open class TaiyiException(
    val errorCode: ErrorCode,
    override val message: String = errorCode.defaultMessage,
    override val cause: Throwable? = null
) : RuntimeException(message, cause) {

    /**
     * 转换为 API 响应格式
     */
    fun toApiResponse(): Map<String, Any?> = mapOf(
        "success" to false,
        "errorCode" to errorCode.code,
        "errorType" to errorCode.name,
        "message" to message,
        "timestamp" to System.currentTimeMillis()
    )
}

/**
 * 错误码枚举
 */
enum class ErrorCode(val code: Int, val httpStatus: Int, val defaultMessage: String) {
    // 通用错误 (1000-1099)
    UNKNOWN_ERROR(1000, 500, "Unknown error occurred"),
    INVALID_PARAMETER(1001, 400, "Invalid parameter"),
    RESOURCE_NOT_FOUND(1002, 404, "Resource not found"),
    OPERATION_TIMEOUT(1003, 504, "Operation timed out"),
    RATE_LIMIT_EXCEEDED(1004, 429, "Rate limit exceeded"),
    SERVICE_OVERLOADED(1005, 503, "Service is overloaded, retry later"),

    // 认证错误 (1100-1199)
    AUTH_FAILED(1100, 401, "Authentication failed"),
    INVALID_CREDENTIALS(1101, 401, "Invalid username or password"),
    TOKEN_EXPIRED(1102, 401, "Token has expired"),
    TOKEN_INVALID(1103, 401, "Invalid token"),
    PERMISSION_DENIED(1104, 403, "Permission denied"),
    CLIENT_ID_INVALID(1105, 400, "Invalid client ID"),

    // 存储错误 (1200-1299)
    STORAGE_ERROR(1200, 500, "Storage operation failed"),
    STORAGE_CONNECTION_ERROR(1201, 503, "Storage connection failed"),
    STORAGE_TIMEOUT(1202, 504, "Storage operation timed out"),
    CACHE_ERROR(1203, 500, "Cache operation failed"),
    STORAGE_QUOTA_EXCEEDED(1204, 507, "Storage quota exceeded"),

    // MQTT 协议错误 (1300-1399)
    MQTT_PROTOCOL_ERROR(1300, 400, "MQTT protocol error"),
    TOPIC_INVALID(1301, 400, "Invalid topic name"),
    TOPIC_FILTER_INVALID(1302, 400, "Invalid topic filter"),
    QOS_NOT_SUPPORTED(1303, 400, "QoS level not supported"),
    MESSAGE_TOO_LARGE(1304, 413, "Message payload too large"),

    // 规则引擎错误 (1400-1499)
    RULE_COMPILE_ERROR(1400, 400, "Rule compilation failed"),
    RULE_EXECUTE_ERROR(1401, 500, "Rule execution failed"),
    RULE_NOT_FOUND(1402, 404, "Rule not found"),
    RULE_INVALID_SQL(1403, 400, "Invalid SQL expression"),
    RULE_INVALID_SCRIPT(1404, 400, "Invalid script expression"),

    // 集群错误 (1500-1599)
    CLUSTER_ERROR(1500, 500, "Cluster operation failed"),
    NODE_NOT_FOUND(1501, 404, "Cluster node not found"),
    CLUSTER_SYNC_ERROR(1502, 500, "Cluster synchronization failed"),

    // 连接器错误 (1600-1699)
    CONNECTOR_ERROR(1600, 500, "Connector operation failed"),
    CONNECTOR_NOT_FOUND(1601, 404, "Connector not found"),
    CONNECTOR_CONNECTION_ERROR(1602, 503, "Connector connection failed")
}

/**
 * 认证异常
 */
class AuthException(
    errorCode: ErrorCode = ErrorCode.AUTH_FAILED,
    message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
    val mqttReturnCode: MqttConnectReturnCode? = null
) : TaiyiException(errorCode, message, cause)

/**
 * 存储异常
 */
class StorageException(
    errorCode: ErrorCode = ErrorCode.STORAGE_ERROR,
    message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
    val cacheName: String? = null
) : TaiyiException(errorCode, message, cause)

/**
 * MQTT 协议异常
 */
class MqttProtocolException(
    errorCode: ErrorCode = ErrorCode.MQTT_PROTOCOL_ERROR,
    message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
    val clientId: String? = null
) : TaiyiException(errorCode, message, cause)

/**
 * 规则引擎异常
 */
class RuleEngineException(
    errorCode: ErrorCode = ErrorCode.RULE_EXECUTE_ERROR,
    message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
    val ruleId: String? = null
) : TaiyiException(errorCode, message, cause)

/**
 * 消息处理异常
 */
class MessageProcessingException(
    errorCode: ErrorCode = ErrorCode.UNKNOWN_ERROR,
    message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
    val messageId: Int? = null,
    val topic: String? = null
) : TaiyiException(errorCode, message, cause)

/**
 * 集群异常
 */
class ClusterException(
    errorCode: ErrorCode = ErrorCode.CLUSTER_ERROR,
    message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
    val nodeId: String? = null
) : TaiyiException(errorCode, message, cause)

/**
 * 连接器异常
 */
class ConnectorException(
    errorCode: ErrorCode = ErrorCode.CONNECTOR_ERROR,
    message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
    val connectorId: String? = null,
    val connectorType: String? = null
) : TaiyiException(errorCode, message, cause)
