package com.wind.taiyi.utils

import com.wind.taiyi.codec.MqttPropertiesJson
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*

class MqttPropertiesJsonTest {

  @Test
  fun testEncodeDecodeStringProperty() {
    val properties = MqttProperties()
    properties.add(MqttProperties.StringProperty(
      MqttPropertyType.CONTENT_TYPE.value(),
      "application/json"
    ))

    val jsonArray = MqttPropertiesJson.toJson(properties)
    val decoded = MqttPropertiesJson.fromJson(jsonArray)

    assertEquals(1, decoded.listAll().size)
    val prop = decoded.getProperty(MqttPropertyType.CONTENT_TYPE.value())
    assertNotNull(prop)
    assertEquals("application/json", (prop as MqttProperties.StringProperty).value())
  }

  @Test
  fun testEncodeDecodeIntegerProperty() {
    val properties = MqttProperties()
    properties.add(MqttProperties.IntegerProperty(
      MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value(),
      3600
    ))

    val jsonArray = MqttPropertiesJson.toJson(properties)
    val decoded = MqttPropertiesJson.fromJson(jsonArray)

    val prop = decoded.getProperty(MqttPropertyType.PUBLICATION_EXPIRY_INTERVAL.value())
    assertEquals(3600, (prop as MqttProperties.IntegerProperty).value())
  }

  @Test
  fun testEncodeDecodeUserProperty() {
    val properties = MqttProperties()
    properties.add(MqttProperties.UserProperty("priority", "high"))

    val jsonArray = MqttPropertiesJson.toJson(properties)
    val decoded = MqttPropertiesJson.fromJson(jsonArray)

    val userProps = decoded.getProperty(MqttPropertyType.USER_PROPERTY.value())
      as MqttProperties.UserProperties
    assertEquals(1, userProps.value().size)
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

    val jsonArray = MqttPropertiesJson.toJson(properties)
    val decoded = MqttPropertiesJson.fromJson(jsonArray)

    val prop = decoded.getProperty(MqttPropertyType.CORRELATION_DATA.value())
    assertTrue((prop as MqttProperties.BinaryProperty).value().contentEquals(binaryData))
  }

  @Test
  fun testEncodeDecodeMultipleProperties() {
    val properties = MqttProperties()
    properties.add(MqttProperties.StringProperty(
      MqttPropertyType.CONTENT_TYPE.value(), "text/plain"
    ))
    properties.add(MqttProperties.IntegerProperty(
      MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), 300
    ))
    properties.add(MqttProperties.UserProperty("version", "1.0"))

    val jsonArray = MqttPropertiesJson.toJson(properties)
    val decoded = MqttPropertiesJson.fromJson(jsonArray)

    assertEquals(3, decoded.listAll().size)
  }

  @Test
  fun testEncodeDecodeEmptyProperties() {
    val properties = MqttProperties.NO_PROPERTIES

    val jsonArray = MqttPropertiesJson.toJson(properties)
    val decoded = MqttPropertiesJson.fromJson(jsonArray)

    assertEquals(0, decoded.listAll().size)
  }
}
