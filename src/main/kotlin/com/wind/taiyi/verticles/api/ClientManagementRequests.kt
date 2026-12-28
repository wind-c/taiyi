package com.wind.taiyi.verticles.api

import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.SessionOwnerHeaders
import com.wind.taiyi.common.TimeConstant
import com.wind.taiyi.exception.ErrorCode
import com.wind.taiyi.exception.TaiyiException
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.storage.ClientRecord
import io.vertx.core.Vertx
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withTimeout

internal object ClientManagementRequests {
    suspend fun kick(vertx: Vertx, clientId: String) {
        val client = lookup(clientId)
        // A failed final close commit may already project offline while its sealed
        // runtime still owns recovery. The exact owner decides whether it can retry.
        val reply = request<Boolean>(vertx, EventBusAddress.clientKickAddr(owner(client).nodeId), client)
        if (reply != true) throw TaiyiException(ErrorCode.CLUSTER_ERROR, "Client termination was not confirmed")
    }

    suspend fun status(vertx: Vertx, clientId: String): JsonObject {
        val client = lookup(clientId)
        if (!client.isConnected) return JsonObject().put("clientId", clientId).put("online", false)
        return request(vertx, EventBusAddress.clientStatusAddr(owner(client).nodeId), client)
    }

    private fun owner(client: ClientRecord) = client.sessionOwner?.takeIf { it.clientId == client.id && it.nodeId == client.nodeId }
        ?: throw TaiyiException(ErrorCode.SERVICE_OVERLOADED, "Client owner is unavailable")

    private suspend fun lookup(clientId: String): ClientRecord =
        try {
            withTimeout(TimeConstant.STORAGE_ACCESS_TIMEOUT) {
                awaitApiStorage { Application.storageManager.clientStorage.getClient(clientId) }
            }
        } catch (timeout: TimeoutCancellationException) {
            currentCoroutineContext().ensureActive()
            throw TaiyiException(ErrorCode.OPERATION_TIMEOUT, "Client lookup timed out", timeout)
        } catch (failure: Exception) {
            failure.rethrowIfCancelledOrOverloaded()
            throw TaiyiException(ErrorCode.STORAGE_ERROR, "Client lookup failed", failure)
        } ?: throw TaiyiException(ErrorCode.RESOURCE_NOT_FOUND, "Client not found")

    private suspend fun <T> request(vertx: Vertx, address: String, client: ClientRecord): T =
        try {
            vertx.eventBus().request<T>(address, client.id,
                SessionOwnerHeaders.options(owner(client), TimeConstant.EVENTBUS_REQUEST_TIMEOUT)).coAwait().body()
        } catch (failure: ReplyException) {
            val error = when (failure.failureType()) {
                ReplyFailure.NO_HANDLERS -> ErrorCode.SERVICE_OVERLOADED
                ReplyFailure.TIMEOUT -> ErrorCode.OPERATION_TIMEOUT
                else -> when (failure.failureCode()) {
                    404 -> ErrorCode.RESOURCE_NOT_FOUND
                    503 -> ErrorCode.SERVICE_OVERLOADED
                    504 -> ErrorCode.OPERATION_TIMEOUT
                    else -> ErrorCode.CLUSTER_ERROR
                }
            }
            throw TaiyiException(error, error.defaultMessage, failure)
        }
}
