package com.wind.taiyi.codec

import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject

/**
 * 统一的 EventBus 响应格式
 * 使用 JsonObject 作为通用数据容器
 */
data class EventBusResponse(
    val success: Boolean,
    val data: JsonObject? = null,
    val error: ErrorInfo? = null,
    val metadata: Map<String, Any>? = null
) {
    data class ErrorInfo(
        val code: Int,
        val reason: String,
        val failureType: String? = null,
        val retryable: Boolean = false
    ) {
        fun toJsonObject(): JsonObject {
            return JsonObject()
              .put("code", code)
              .put("reason", reason)
              .apply { failureType?.let { put("failureType", it) } }
              .put("retryable", retryable)
        }

        companion object {
            fun fromJsonObject(json: JsonObject): ErrorInfo {
                return ErrorInfo(
                    code = json.getInteger("code"),
                    reason = json.getString("reason"),
                    failureType = json.getString("failureType"),
                    retryable = json.getBoolean("retryable", false)
                )
            }
        }
    }

    /**
     * 将响应转换为 JsonObject
     */
    fun toJsonObject(): JsonObject {
        val json = JsonObject().put("success", success)
        data?.let { json.put("data", it) }
        error?.let { json.put("error", it.toJsonObject()) }
        metadata?.let { json.put("metadata", JsonObject(it)) }
        return json
    }

    /**
     * 类型安全地提取 data 字段为指定类型
     */
    inline fun <reified T> getDataAs(): T? {
        return data?.mapTo(T::class.java)
    }

    /**
     * 类型安全地提取 data 字段为指定类型,如果为 null 则返回默认值
     */
    inline fun <reified T> getDataAsOrDefault(default: T): T {
        return data?.mapTo(T::class.java) ?: default
    }

    /**
     * 检查是否包含特定错误码
     */
    fun hasErrorCode(code: Int): Boolean {
        return error?.code == code
    }

    /**
     * 检查错误是否可重试
     */
    fun isRetryable(): Boolean {
        return error?.retryable == true
    }

    companion object {
        // 错误码常量
        const val SUCCESS = 0
        const val TARGET_NOT_FOUND = 1001
        const val FORWARD_FAILED = 1002
        const val INTERNAL_ERROR = 1003
        const val INVALID_REQUEST = 1004
        const val EVENTBUS_TIMEOUT = 2000
        const val EVENTBUS_NO_HANDLERS = 2001
        const val EVENTBUS_RECIPIENT_FAILURE = 2002
        const val EVENTBUS_ERROR = 2003

        /**
         * 创建成功响应
         */
        fun success(data: Any? = null, metadata: Map<String, Any>? = null): EventBusResponse {
            val jsonData = when (data) {
                null -> null
                is JsonObject -> data
                else -> JsonObject.mapFrom(data)
            }
            return EventBusResponse(success = true, data = jsonData, metadata = metadata)
        }

        /**
         * 创建业务失败响应
         */
        fun failure(code: Int, reason: String, retryable: Boolean = false): EventBusResponse {
            return EventBusResponse(
                success = false,
                error = ErrorInfo(code, reason, retryable = retryable)
            )
        }

        /**
         * 从 ReplyException 创建响应
         */
        fun fromReplyException(e: ReplyException): EventBusResponse {
            val (code, retryable) = when (e.failureType()) {
                ReplyFailure.TIMEOUT -> EVENTBUS_TIMEOUT to true
                ReplyFailure.NO_HANDLERS -> EVENTBUS_NO_HANDLERS to true
                ReplyFailure.RECIPIENT_FAILURE -> EVENTBUS_RECIPIENT_FAILURE to false
                ReplyFailure.ERROR -> EVENTBUS_ERROR to false
                else -> EVENTBUS_ERROR to false
            }

            return EventBusResponse(
                success = false,
                error = ErrorInfo(
                    code = code,
                    reason = e.message ?: "EventBus failure",
                    failureType = e.failureType().name,
                    retryable = retryable
                )
            )
        }

        /**
         * 从普通异常创建响应
         */
        fun fromException(e: Exception, code: Int = INTERNAL_ERROR): EventBusResponse {
            return EventBusResponse(
                success = false,
                error = ErrorInfo(
                    code = code,
                    reason = e.message ?: "Unknown error",
                    retryable = false
                )
            )
        }

        /**
         * 从 JsonObject 解析响应
         */
        fun fromJsonObject(json: JsonObject): EventBusResponse {
            val success = json.getBoolean("success", false)
            val data = json.getJsonObject("data")
            val metadata = json.getJsonObject("metadata")?.map

            val error = json.getJsonObject("error")?.let { errorJson ->
                ErrorInfo.fromJsonObject(errorJson)
            }

            return EventBusResponse(success, data, error, metadata)
        }
    }
}
