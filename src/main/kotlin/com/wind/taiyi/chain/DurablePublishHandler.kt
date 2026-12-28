package com.wind.taiyi.chain

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.PublicationExtensions
import io.vertx.core.json.JsonObject

/**
 * Extension effect that can run after acceptance without a live MQTT connection.
 * Implementations must preserve the meaning of an id/version across restarts. Explicit unregistration
 * unloads its resolver; registering that version again promises compatibility with accepted work.
 * The registry rejects replacement of a live resolver but cannot verify plugin code compatibility.
 */
interface DurablePublishHandler {
    val id: String
    val version: Int
    suspend fun handle(context: DurablePublishContext)
}

class DurablePublishContext(
    val publicationId: String,
    val sourceClientId: String,
    val publication: JsonPublishMessage,
    val extensions: PublicationExtensions
) {
    fun publicationMetadata(): JsonObject = extensions.metadata()
}
