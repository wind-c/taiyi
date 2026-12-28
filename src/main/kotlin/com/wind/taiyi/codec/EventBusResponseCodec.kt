package com.wind.taiyi.codec

import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.MessageCodec
import io.vertx.core.json.JsonObject

/**
 * Codec for EventBusResponse
 * Used to transmit EventBusResponse over the EventBus
 */
class EventBusResponseCodec : MessageCodec<EventBusResponse, EventBusResponse> {

    override fun encodeToWire(buffer: Buffer, response: EventBusResponse) {
        val json = response.toJsonObject()
        val encoded = json.encode()
        val bytes = encoded.toByteArray(Charsets.UTF_8)

        // Write length
        buffer.appendInt(bytes.size)
        // Write data
        buffer.appendBytes(bytes)
    }

    override fun decodeFromWire(pos: Int, buffer: Buffer): EventBusResponse {
        // Read length
        val length = buffer.getInt(pos)
        // Read data
        val bytes = buffer.getBytes(pos + 4, pos + 4 + length)
        val jsonStr = String(bytes, Charsets.UTF_8)
        val json = JsonObject(jsonStr)

        return EventBusResponse.fromJsonObject(json)
    }

    override fun transform(response: EventBusResponse): EventBusResponse {
        // No transformation needed for local transmission
        return response
    }

    override fun name(): String {
        return "EventBusResponseCodec"
    }

    override fun systemCodecID(): Byte {
        return -1 // User-defined codec
    }
}
