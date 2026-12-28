package com.wind.taiyi.codec

import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.MessageCodec
import org.apache.fory.Fory
import org.apache.fory.config.Language
import org.apache.fory.serializer.kotlin.KotlinSerializers

class TransForyPublishMessageCodec : MessageCodec<TransForyPublishMessage, TransForyPublishMessage> {

    private val fory = Fory.builder()
      .withLanguage(Language.JAVA)
      .requireClassRegistration(true)
      .build()

    init {
        KotlinSerializers.registerSerializers(fory)
        fory.register(ForyPublishMessage::class.java)
    }

    override fun encodeToWire(buffer: Buffer, msg: TransForyPublishMessage) {
        buffer.appendBytes(fory.serialize(msg))
    }

    override fun decodeFromWire(pos: Int, buffer: Buffer): TransForyPublishMessage {
        return fory.deserialize(buffer.bytes) as TransForyPublishMessage
    }

    override fun transform(msg: TransForyPublishMessage) = msg
    override fun name() = "TransForyPublishMessage"
    override fun systemCodecID(): Byte = -1
}
