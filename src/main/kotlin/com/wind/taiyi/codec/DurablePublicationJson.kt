package com.wind.taiyi.codec

import com.wind.taiyi.common.DurablePublishHandlerRef
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.PublicationSource
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.util.UUID

/** Explicit wire values keep a durable claim independent of native object serialization. */
object DurablePublicationJson {
    fun encode(publication: DurablePublication): JsonObject {
        publication.extensions.validate()
        val source = when (val value = publication.source) {
            is PublicationSource.Will -> JsonObject().put("type", "will").put("willId", value.willId)
            is PublicationSource.Qos2 -> JsonObject().put("type", "qos2").put("exchangeId", value.exchangeId.toString())
        }
        val extensions = publication.extensions
        return JsonObject()
            .put("publicationId", publication.publicationId)
            .put("sourceOwner", SessionOwnerJson.encode(publication.sourceOwner))
            .put("publication", publication.publication.toJson())
            .put("scheduledAtMillis", publication.scheduledAtMillis)
            .put("attempt", publication.attempt).put("claimId", publication.claimId)
            .put("leaseUntilMillis", publication.leaseUntilMillis)
            .put("firstPublishedAtMillis", publication.firstPublishedAtMillis)
            .put("expiryStartedAtMillis", publication.expiryStartedAtMillis)
            .put("source", source)
            .put("extensions", JsonObject().put("schemaVersion", extensions.schemaVersion)
                .put("metadata", extensions.metadata()).put("handlers", JsonArray(extensions.handlers.map {
                    JsonObject().put("id", it.id).put("version", it.version)
                })))
    }

    fun decode(json: JsonObject): DurablePublication {
        val source = requireNotNull(json.getJsonObject("source"))
        val decodedSource = when (source.getString("type")) {
            "will" -> PublicationSource.Will(requireNotNull(source.getString("willId")))
            "qos2" -> PublicationSource.Qos2(UUID.fromString(requireNotNull(source.getString("exchangeId"))))
            else -> throw IllegalArgumentException("Unsupported durable publication source")
        }
        val extensions = requireNotNull(json.getJsonObject("extensions"))
        require(extensions.getInteger("schemaVersion") == PublicationExtensions.EMPTY.schemaVersion) {
            "Unsupported publication extension schema version"
        }
        val handlers = requireNotNull(extensions.getJsonArray("handlers")).map { value ->
            val handler = value as? JsonObject ?: throw IllegalArgumentException("Invalid publication handler")
            DurablePublishHandlerRef(requireNotNull(handler.getString("id")), requireNotNull(handler.getInteger("version")))
        }
        val message = requireNotNull(json.getJsonObject("publication"))
        return DurablePublication(requireNotNull(json.getString("publicationId")),
            SessionOwnerJson.decode(requireNotNull(json.getJsonObject("sourceOwner"))),
            JsonPublishMessage(requireNotNull(message.getInteger("messageId")), requireNotNull(message.getInteger("qosLevel")),
                requireNotNull(message.getBoolean("isDup")), requireNotNull(message.getBoolean("isRetain")),
                requireNotNull(message.getString("topicName")), requireNotNull(message.getBinary("payload")),
                message.getJsonArray("properties")),
            requireNotNull(json.getLong("scheduledAtMillis")), requireNotNull(json.getInteger("attempt")),
            requireNotNull(json.getString("claimId")), requireNotNull(json.getLong("leaseUntilMillis")),
            requireNotNull(json.getLong("firstPublishedAtMillis")), requireNotNull(json.getLong("expiryStartedAtMillis")),
            decodedSource, PublicationExtensions.freeze(requireNotNull(extensions.getJsonObject("metadata")), handlers))
    }

    fun encodeTarget(target: PublicationDeliveryTarget): JsonObject = JsonObject()
        .put("clientId", target.clientId).put("sessionId", target.sessionId)
        .put("effectiveQos", target.effectiveQos).put("isRetain", target.isRetain)
        .put("subscriptionIdentifiers", JsonArray(target.subscriptionIdentifiers))

    fun decodeTarget(json: JsonObject): PublicationDeliveryTarget {
        val identifiers = requireNotNull(json.getJsonArray("subscriptionIdentifiers")).map { value ->
            require(value is Int && value in 1..268435455) { "Invalid publication subscription identifier" }
            value
        }
        return PublicationDeliveryTarget(requireNotNull(json.getString("clientId")),
            requireNotNull(json.getString("sessionId")), requireNotNull(json.getInteger("effectiveQos")),
            requireNotNull(json.getBoolean("isRetain")), identifiers).also {
            require(it.clientId.isNotEmpty() && it.sessionId.isNotEmpty() && it.effectiveQos in 0..2) {
                "Invalid publication delivery target"
            }
        }
    }
}
