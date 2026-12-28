package com.wind.taiyi.utils

import com.wind.taiyi.codec.MqttPropertiesCodec
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*

class MqttPropertiesCodecTest {

  private fun createComplexProperties(): MqttProperties {
    val properties = MqttProperties()
    properties.add(MqttProperties.StringProperty(
      MqttPropertyType.CONTENT_TYPE.value(), "text/json"
    ))
    properties.add(MqttProperties.StringProperty(
      MqttPropertyType.RESPONSE_TOPIC.value(), "/response/topic"
    ))
    properties.add(MqttProperties.IntegerProperty(
      MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 3600
    ))
    properties.add(MqttProperties.IntegerProperty(
      MqttPropertyType.TOPIC_ALIAS.value(), 3
    ))
    properties.add(MqttProperties.UserProperty("priority", "high"))
    properties.add(MqttProperties.UserProperty("version", "1.0"))
    properties.add(MqttProperties.BinaryProperty(
      MqttPropertyType.CORRELATION_DATA.value(),
      ByteArray(16) { it.toByte() }
    ))
    return properties
  }

  @Test
  fun testEncodeDecodeStringProperty() {
    // 创建包含字符串属性的 MqttProperties
    val properties = createComplexProperties()

    // 编码MqttPropertiesCodec
    val encoded = MqttPropertiesCodec.encode(properties)
    // 解码
    val (decoded, bytesConsumed) = MqttPropertiesCodec.decode(encoded, 0)

    // 验证
    assertEquals(6, decoded.listAll().size)
    val prop = decoded.getProperty(MqttPropertyType.CONTENT_TYPE.value())
    assertNotNull(prop)
    assertEquals("text/json", (prop as MqttProperties.StringProperty).value())
    assertEquals(encoded.length(), bytesConsumed)
  }

  @Test
  fun testEncodeDecodeIntegerProperty() {
    val properties = createComplexProperties()

    val encoded = MqttPropertiesCodec.encode(properties)
    val (decoded, _) = MqttPropertiesCodec.decode(encoded, 0)

    val prop = decoded.getProperty(MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())
    assertEquals(3600, (prop as MqttProperties.IntegerProperty).value())
  }

  @Test
  fun testEncodeDecodeUserProperty() {
    val properties = MqttProperties()
    properties.add(MqttProperties.UserProperty("priority", "high"))
    properties.add(MqttProperties.UserProperty("version", "v1.0"))

    val encoded = MqttPropertiesCodec.encode(properties)
    val (decoded, _) = MqttPropertiesCodec.decode(encoded, 0)

    val userProps = decoded.getProperty(MqttPropertyType.USER_PROPERTY.value())
      as MqttProperties.UserProperties
    assertEquals(2, userProps.value().size)
    assertEquals("priority", userProps.value()[0].key)
    assertEquals("high", userProps.value()[0].value)
  }

  @Test
  fun testEncodeDecodeBinaryProperty() {
    val properties = MqttProperties()
    val binaryData = byteArrayOf(0x01, 0x02, 0x03, 0x04)
    properties.add(MqttProperties.BinaryProperty(
      MqttPropertyType.CORRELATION_DATA.value(),
      binaryData
    ))

    val encoded = MqttPropertiesCodec.encode(properties)
    val (decoded, _) = MqttPropertiesCodec.decode(encoded, 0)

    val prop = decoded.getProperty(MqttPropertyType.CORRELATION_DATA.value())
    assertTrue((prop as MqttProperties.BinaryProperty).value().contentEquals(binaryData))
  }

  @Test
  fun testEncodeDecodeMultipleProperties() {
    val properties = MqttProperties()
    properties.add(MqttProperties.StringProperty(
      MqttPropertyType.CONTENT_TYPE.value(), "application/json"
    ))
    properties.add(MqttProperties.IntegerProperty(
      MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(), 3600
    ))
    properties.add(MqttProperties.UserProperty("version", "1.0"))

    val encoded = MqttPropertiesCodec.encode(properties)
    val (decoded, _) = MqttPropertiesCodec.decode(encoded, 0)

    assertEquals(3, decoded.listAll().size)
  }

  @Test
  fun testEncodeDecodeEmptyProperties() {
    val properties = MqttProperties.NO_PROPERTIES

    val encoded = MqttPropertiesCodec.encode(properties)
    val (decoded, bytesConsumed) = MqttPropertiesCodec.decode(encoded, 0)

    assertEquals(0, decoded.listAll().size)
    assertTrue(bytesConsumed > 0)
  }
}
