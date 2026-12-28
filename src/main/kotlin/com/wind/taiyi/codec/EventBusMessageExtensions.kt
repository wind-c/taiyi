package com.wind.taiyi.codec

import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonObject

/**
 * 回复成功响应
 */
fun Message<*>.replySuccess(data: Any? = null, metadata: Map<String, Any>? = null) {
    reply(EventBusResponse.success(data, metadata).toJsonObject())
}

/**
 * 回复失败响应
 */
fun Message<*>.replyFailure(code: Int, reason: String, retryable: Boolean = false) {
    reply(EventBusResponse.failure(code, reason, retryable).toJsonObject())
}

/**
 * 回复异常响应
 */
fun Message<*>.replyException(e: Exception, code: Int = EventBusResponse.INTERNAL_ERROR) {
    reply(EventBusResponse.fromException(e, code).toJsonObject())
}

/**
 * 从 Message 的 body 解析 EventBusResponse
 */
fun Message<JsonObject>.parseResponse(): EventBusResponse {
    return EventBusResponse.fromJsonObject(body())
}

