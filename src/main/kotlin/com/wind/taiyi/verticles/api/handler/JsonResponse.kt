package com.wind.taiyi.verticles.api.handler

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject

/**
 * Standard JSON response wrapper for API responses
 */
object JsonResponse {

    /**
     * Create a success response
     */
    fun success(data: Any?, total: Int? = null, page: Int? = null, size: Int? = null): JsonObject {
        val response = JsonObject()
            .put("success", true)
            .put("data", data)

        total?.let { response.put("total", it) }
        page?.let { response.put("page", it) }
        size?.let { response.put("size", it) }

        return response
    }

    /**
     * Create a success response with just data
     */
    fun success(data: JsonObject): JsonObject {
        return JsonObject()
            .put("success", true)
            .put("data", data)
    }

    /**
     * Create an error response
     */
    fun error(message: String, detail: String? = null): JsonObject {
        return JsonObject()
            .put("success", false)
            .put("error", message)
            .apply {
                detail?.let { put("detail", it) }
            }
    }

    /**
     * Create a validation error response
     */
    fun validationError(field: String, message: String): JsonObject {
        return JsonObject()
            .put("success", false)
            .put("error", "Validation failed")
            .put("field", field)
            .put("message", message)
    }

    /**
     * Create a not found response
     */
    fun notFound(resource: String): JsonObject {
        return JsonObject()
            .put("success", false)
            .put("error", "Not found")
            .put("resource", resource)
    }

    fun storageQuotaExceeded(exception: com.wind.taiyi.exception.StorageQuotaExceededException): JsonObject {
        return JsonObject()
            .put("success", false)
            .put("error", "Storage quota exceeded")
            .put("errorCode", exception.errorCode.code)
            .put("errorType", exception.errorCode.name)
            .put("message", exception.message)
            .put("resource", exception.resource.key)
            .put("dimension", exception.dimension.key)
            .put("limit", exception.limit)
            .put("current", exception.current)
            .put("requested", exception.requested)
    }
}
