package com.wind.taiyi.verticles.api

import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.verticles.api.handler.JsonResponse
import io.vertx.ext.web.RoutingContext

internal fun RoutingContext.respondStorageQuotaExceeded(exception: StorageQuotaExceededException) {
    response()
        .setStatusCode(exception.errorCode.httpStatus)
        .putHeader("content-type", "application/json")
        .end(JsonResponse.storageQuotaExceeded(exception).encode())
}
