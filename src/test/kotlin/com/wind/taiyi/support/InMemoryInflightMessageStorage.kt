package com.wind.taiyi.support

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.storage.InflightMessageStorage
import java.util.concurrent.ConcurrentHashMap

/** Test storage with the same direction and snapshot boundaries as the Ignite implementation. */
class InMemoryInflightMessageStorage : InflightMessageStorage {
    private data class Key(val clientId: String, val messageId: Int)

    private val messages = ConcurrentHashMap<Key, InflightMessage>()

    override fun saveInflightMessage(clientId: String, messageId: Int, inflightMessage: InflightMessage): Boolean {
        messages[Key(clientId, messageId)] = snapshot(inflightMessage)
        return true
    }

    override fun getInflightMessage(clientId: String, messageId: Int): InflightMessage? =
        messages[Key(clientId, messageId)]?.let(::snapshot)

    override fun removeInflightMessage(clientId: String, messageId: Int): Boolean =
        messages.remove(Key(clientId, messageId)) != null

    override fun getInflightMessagesByClient(clientId: String): List<InflightMessage> =
        messages.entries.asSequence()
            .filter { (key, _) -> key.clientId == clientId && key.messageId > 0 }
            .map { (_, message) -> snapshot(message) }
            .toList()

    override fun hasInboundQos2Messages(clientId: String): Boolean =
        messages.keys.any { it.clientId == clientId && it.messageId < 0 }

    override fun removeInflightMessagesByClient(clientId: String) {
        messages.keys.removeIf { it.clientId == clientId }
    }

    override fun removeOutboundInflightMessagesByClient(clientId: String) {
        messages.keys.removeIf { it.clientId == clientId && it.messageId > 0 }
    }

    private fun snapshot(message: InflightMessage): InflightMessage =
        message.copy(message = JsonPublishMessage.from(message.message).toMqttPublishMessage())
}
