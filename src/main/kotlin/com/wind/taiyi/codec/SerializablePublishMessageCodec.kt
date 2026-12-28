package com.wind.taiyi.codec

import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.MessageCodec
import io.vertx.core.json.JsonObject

/**
 * EventBus Codec for SerializablePublishMessage
 * 使用 JSON 序列化实现跨节点传递
 */
class SerializablePublishMessageCodec : MessageCodec<SerializablePublishMessage, SerializablePublishMessage> {

    override fun encodeToWire(buffer: Buffer, spm: SerializablePublishMessage) {
        // 将整个对象转换为 JSON
        val json = JsonObject()
          .put("targetNodeId", spm.targetNodeId)
          .put("subscriberIds", spm.subscriberIds)
          .put("clientId", spm.clientId)
          .put("nodeId", spm.nodeId)
          .put("actualTopic", spm.actualTopic)
          .put("timestamp", spm.timestamp)
          .put("message", spm.message.toJson())

        val encoded = json.encode()
        buffer.appendInt(encoded.length)
        buffer.appendString(encoded)
    }

    override fun decodeFromWire(pos: Int, buffer: Buffer): SerializablePublishMessage {
        var position = pos

        // 读取 JSON 字符串长度
        val length = buffer.getInt(position)
        position += 4

        // 读取 JSON 字符串
        val jsonStr = buffer.getString(position, position + length)
        val json = JsonObject(jsonStr)

        // 重建对象
        return SerializablePublishMessage(
            targetNodeId = json.getString("targetNodeId"),
            subscriberIds = json.getJsonArray("subscriberIds")?.mapNotNull{ it?.toString() }?.toSet(),
            clientId = json.getString("clientId"),
            nodeId = json.getString("nodeId"),
            actualTopic = json.getString("actualTopic"),
            timestamp = json.getLong("timestamp"),
            message = JsonPublishMessage(json.getJsonObject("message"))
        )
    }

    override fun transform(spm: SerializablePublishMessage): SerializablePublishMessage {
        // 本地传递时直接返回原对象,无需序列化
        return spm
    }

    override fun name(): String {
        return "SerializablePublishMessageCodec"
    }

    override fun systemCodecID(): Byte {
        return -1 // 用户自定义 codec
    }
}
