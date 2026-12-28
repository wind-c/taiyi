package com.wind.taiyi.codec

import com.wind.taiyi.storage.SessionOwner
import io.vertx.core.json.JsonObject
import java.util.UUID

/** The complete physical connection fence travels with routing controls and deliveries. */
object SessionOwnerJson {
    fun encode(owner: SessionOwner): JsonObject = JsonObject()
        .put("clientId", owner.clientId).put("sessionId", owner.sessionId).put("epoch", owner.epoch)
        .put("nodeId", owner.nodeId).put("nodeBootId", owner.nodeBootId.toString()).put("connectionId", owner.connectionId)

    fun decode(json: JsonObject): SessionOwner = SessionOwner(
        requireNotNull(json.getString("clientId")), requireNotNull(json.getString("sessionId")),
        requireNotNull(json.getLong("epoch")), requireNotNull(json.getString("nodeId")),
        UUID.fromString(requireNotNull(json.getString("nodeBootId"))), requireNotNull(json.getString("connectionId")))
}
