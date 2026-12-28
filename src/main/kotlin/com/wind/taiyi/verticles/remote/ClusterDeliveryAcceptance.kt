package com.wind.taiyi.verticles.remote

import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.parseResponse
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.EventBus
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import org.slf4j.LoggerFactory

private const val FINAL_DELIVERY_ATTEMPTS = 2
internal const val FINAL_DELIVERY_TIMEOUT_MS = 2_000L
internal const val REQUIRE_CURRENT_OWNERS_HEADER = "taiyi-require-current-owners"

// Leave time at each upstream hop for routing and processing the downstream reply.
internal const val SHARD_OWNER_TIMEOUT_MS = FINAL_DELIVERY_ATTEMPTS * FINAL_DELIVERY_TIMEOUT_MS + 1_000L
internal const val INGRESS_DISTRIBUTION_TIMEOUT_MS = SHARD_OWNER_TIMEOUT_MS + 1_000L
// Sharded ingress can resolve the current owner after collecting all shard replies.
internal const val SHARDED_INGRESS_DISTRIBUTION_TIMEOUT_MS =
    INGRESS_DISTRIBUTION_TIMEOUT_MS + FINAL_DELIVERY_ATTEMPTS * FINAL_DELIVERY_TIMEOUT_MS

private val logger = LoggerFactory.getLogger("com.wind.taiyi.verticles.remote.ClusterDeliveryAcceptance")

/** Retry only the final hop, with the same envelope for receiver-side deduplication. */
internal suspend fun EventBus.requestFinalDelivery(
    address: String,
    publication: TransmissiblePublishMessage,
    requireCurrentOwners: Boolean = false
): EventBusResponse {
    var lastError: EventBusResponse? = null
    repeat(FINAL_DELIVERY_ATTEMPTS) { attempt ->
        val response = try {
            val options = DeliveryOptions().setSendTimeout(FINAL_DELIVERY_TIMEOUT_MS)
            if (requireCurrentOwners) options.addHeader(REQUIRE_CURRENT_OWNERS_HEADER, "true")
            request<JsonObject>(address, publication, options).coAwait().parseResponse()
        } catch (e: ReplyException) {
            EventBusResponse.fromReplyException(e)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Unexpected error sending to $address (attempt ${attempt + 1}/$FINAL_DELIVERY_ATTEMPTS)", e)
            EventBusResponse.fromException(e, EventBusResponse.FORWARD_FAILED)
        }
        if (response.success) return response
        logger.warn("EventBus request to {} failed (attempt {}/{}): {}",
            address, attempt + 1, FINAL_DELIVERY_ATTEMPTS, response.error?.reason)
        if (!response.isRetryable()) return response
        lastError = response
    }
    return checkNotNull(lastError)
}
