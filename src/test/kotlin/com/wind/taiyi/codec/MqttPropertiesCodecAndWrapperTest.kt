package com.wind.taiyi.codec

import com.wind.taiyi.utils.MqttPropertyWrapper.MqttPropType
import com.wind.taiyi.utils.MqttPropertyWrapper.getContentType
import com.wind.taiyi.utils.MqttPropertyWrapper.getCorrelationData
import com.wind.taiyi.utils.MqttPropertyWrapper.getPublicationExpiryInterval
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleBinaryProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleIntegerProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleStringProp
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.buffer.Buffer
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class MqttPropertiesCodecAndWrapperTest {

    @Test
    fun `setSingle properties replace existing values instead of duplicating them on wire`() {
        val props = MqttProperties()
        props.setSingleIntegerProp(MqttPropType.PUBLICATION_EXPIRY_INTERVAL, 120)
        props.setSingleIntegerProp(MqttPropType.PUBLICATION_EXPIRY_INTERVAL, 45)
        props.setSingleStringProp(MqttPropType.CONTENT_TYPE, "text/plain")
        props.setSingleStringProp(MqttPropType.CONTENT_TYPE, "application/json")
        props.setSingleBinaryProp(MqttPropType.CORRELATION_DATA, byteArrayOf(1, 2))
        props.setSingleBinaryProp(MqttPropType.CORRELATION_DATA, byteArrayOf(3, 4, 5))

        assertEquals(1, props.getProperties(0x02).size, "PUBLICATION_EXPIRY_INTERVAL must not duplicate")
        assertEquals(45, props.getPublicationExpiryInterval())
        assertEquals(1, props.getProperties(0x03).size, "CONTENT_TYPE must not duplicate")
        assertEquals("application/json", props.getContentType())
        assertEquals(1, props.getProperties(0x09).size, "CORRELATION_DATA must not duplicate")
        assertArrayEquals(byteArrayOf(3, 4, 5), props.getCorrelationData())

        val encoded = MqttPropertiesCodec.encode(props)
        val (decoded, _) = MqttPropertiesCodec.decode(encoded, 0)
        assertEquals(1, decoded.getProperties(0x02).size)
        assertEquals(45, decoded.getPublicationExpiryInterval())
        assertEquals("application/json", decoded.getContentType())
        assertArrayEquals(byteArrayOf(3, 4, 5), decoded.getCorrelationData())
    }

    @Test
    fun `decode rejects malformed length, truncated frames, overlong VBI, unknown ID, and duplicate single-value property`() {
        // 1. Negative propertiesLength
        assertThrows(IllegalArgumentException::class.java) {
            MqttPropertiesCodec.decode(Buffer.buffer().appendInt(-1), 0)
        }

        // 2. propertiesLength exceeds buffer bounds
        assertThrows(IllegalArgumentException::class.java) {
            MqttPropertiesCodec.decode(Buffer.buffer().appendInt(10).appendByte(0x01), 0)
        }

        // 3. Truncated 4-byte integer property (0x02 with only 2 bytes)
        assertThrows(IllegalArgumentException::class.java) {
            MqttPropertiesCodec.decode(Buffer.buffer().appendInt(3).appendByte(0x02).appendShort(1), 0)
        }

        // 4. Truncated UTF-8 string property (0x03 declares 10 bytes, only 2 present)
        assertThrows(IllegalArgumentException::class.java) {
            MqttPropertiesCodec.decode(Buffer.buffer().appendInt(5).appendByte(0x03).appendShort(10).appendBytes("ab".toByteArray()), 0)
        }

        // 5. Overlong Variable Byte Integer (> 4 continuation bytes)
        assertThrows(IllegalArgumentException::class.java) {
            MqttPropertiesCodec.decode(
                Buffer.buffer().appendInt(5)
                    .appendByte(0x80.toByte()).appendByte(0x80.toByte())
                    .appendByte(0x80.toByte()).appendByte(0x80.toByte()).appendByte(0x01),
                0
            )
        }

        // 6. Unknown property ID (0x7F)
        assertThrows(IllegalArgumentException::class.java) {
            MqttPropertiesCodec.decode(Buffer.buffer().appendInt(2).appendByte(0x7F).appendByte(0x01), 0)
        }

        // 7. Duplicate single-value property (two 0x02 PUBLICATION_EXPIRY_INTERVAL entries)
        val duplicateExpiry = Buffer.buffer()
            .appendInt(10)
            .appendByte(0x02).appendInt(60)
            .appendByte(0x02).appendInt(30)
        assertThrows(IllegalArgumentException::class.java) {
            MqttPropertiesCodec.decode(duplicateExpiry, 0)
        }
    }
}
