package com.wind.taiyi.common

import com.wind.taiyi.storage.SessionOwner
import io.vertx.core.MultiMap
import io.vertx.core.eventbus.DeliveryOptions
import java.util.UUID

/** Control requests target one connection; a reused client ID or node name is insufficient. */
object SessionOwnerHeaders {
    fun options(owner: SessionOwner, timeoutMillis: Long): DeliveryOptions = DeliveryOptions()
        .setSendTimeout(timeoutMillis)
        .addHeader("taiyi.clientId", owner.clientId)
        .addHeader("taiyi.sessionId", owner.sessionId)
        .addHeader("taiyi.epoch", owner.epoch.toString())
        .addHeader("taiyi.nodeId", owner.nodeId)
        .addHeader("taiyi.nodeBootId", owner.nodeBootId.toString())
        .addHeader("taiyi.connectionId", owner.connectionId)

    fun matches(headers: MultiMap, owner: SessionOwner?): Boolean = owner != null &&
        headers["taiyi.clientId"] == owner.clientId && headers["taiyi.sessionId"] == owner.sessionId &&
        headers["taiyi.epoch"] == owner.epoch.toString() && headers["taiyi.nodeId"] == owner.nodeId &&
        headers["taiyi.nodeBootId"] == owner.nodeBootId.toString() && headers["taiyi.connectionId"] == owner.connectionId

    fun read(headers: MultiMap): SessionOwner = SessionOwner(
        requireNotNull(headers["taiyi.clientId"]), requireNotNull(headers["taiyi.sessionId"]),
        requireNotNull(headers["taiyi.epoch"]).toLong(), requireNotNull(headers["taiyi.nodeId"]),
        UUID.fromString(requireNotNull(headers["taiyi.nodeBootId"])), requireNotNull(headers["taiyi.connectionId"])
    )
}
