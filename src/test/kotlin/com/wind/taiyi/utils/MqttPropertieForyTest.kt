package com.wind.taiyi.utils

import com.wind.taiyi.codec.ForyPublishMessage
import com.wind.taiyi.codec.MqttPropertiesCodec
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import org.apache.fory.Fory
import org.apache.fory.config.Language
import org.apache.fory.serializer.kotlin.KotlinSerializers
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*
import kotlin.system.measureNanoTime

class MqttPropertieForyTest {

  private val fory = Fory.builder()
    .withLanguage(Language.JAVA)
    .requireClassRegistration(true)
    .build()

  init {
    KotlinSerializers.registerSerializers(fory)
    fory.register(ForyPublishMessage::class.java)
    fory.register(MqttQoS::class.java)
    fory.register(MqttProperties::class.java)
    fory.register(MqttProperties.IntegerProperty::class.java)
    fory.register(MqttProperties.StringProperty ::class.java)
    fory.register(MqttProperties.BinaryProperty::class.java)
    fory.register(MqttProperties.UserProperties::class.java)
    fory.register(MqttProperties.UserProperty::class.java)
    fory.register(MqttProperties.StringPair::class.java)
  }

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
      MqttPropertyType.SESSION_EXPIRY_INTERVAL.value(), 300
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
    val message = ForyPublishMessage.from(
      MqttPublishMessageImpl(
        1,
        MqttQoS.AT_LEAST_ONCE,
        false,
        false,
        "test/topic",
        Buffer.buffer("test message"),
        properties
      )
    )

    // 编码MqttPropertiesCodec
    val encoded = fory.serialize(message)
    // 解码
    val decoded = fory.deserialize(encoded) as ForyPublishMessage

    val tmpProperties = decoded.toMqttPublishMessage().properties()
    // 验证
    assertEquals(6, decoded.properties?.size ?: 0)
    val prop = tmpProperties.getProperty(MqttPropertyType.CONTENT_TYPE.value())
    assertNotNull(prop)
    assertEquals("text/json", (prop as MqttProperties.StringProperty).value())
  }

}
