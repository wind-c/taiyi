package com.wind.taiyi.utils

import com.wind.taiyi.codec.ForyPublishMessage
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.util.collection.IntObjectHashMap
import org.apache.fory.Fory
import org.apache.fory.config.Language
import org.apache.fory.logging.LoggerFactory
import org.apache.fory.serializer.kotlin.KotlinSerializers
import org.junit.jupiter.api.Test
import kotlin.system.measureNanoTime

class MqttPropertiesForyPerformanceTest {
  private val fory = Fory.builder()
    .withLanguage(Language.JAVA)
    .withRefTracking(true)
    .requireClassRegistration(false)
    .build()

  init {
    LoggerFactory.disableLogging()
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
    fory.register(IntObjectHashMap::class.java)
  }

  @Test
  fun testEncodingPerformance() {
    val properties = createComplexProperties()
    val warmupIterations = 10000
    val testIterations = 100000

    // Warmup phase
    repeat(warmupIterations) {
      fory.serialize(properties)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        fory.serialize(properties)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesFory.serialize", times)
  }

  @Test
  fun testDecodingPerformance() {
    val properties = createComplexProperties()
    val encoded = fory.serialize(properties)
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      fory.deserialize(encoded)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        fory.deserialize(encoded)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesFory.deserialize", times)
  }

  @Test
  fun testRoundTripPerformance() {
    val properties = createComplexProperties()
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      val encoded = fory.serialize(properties)
      fory.deserialize(encoded)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        val encoded = fory.serialize(properties)
        fory.deserialize(encoded)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesFory Round Trip", times)
  }

  private fun createComplexProperties(): MqttProperties {
    val properties = MqttProperties()
    properties.add(MqttProperties.StringProperty(
      MqttPropertyType.CONTENT_TYPE.value(), "application/json"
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

  private fun printPerformanceStats(name: String, times: List<Long>) {
    val sorted = times.sorted()
    val avg = times.average()
    val min = sorted.first()
    val max = sorted.last()
    val p50 = sorted[sorted.size / 2]
    val p95 = sorted[(sorted.size * 0.95).toInt()]
    val p99 = sorted[(sorted.size * 0.99).toInt()]

    println("=== $name 性能统计 ===")
    println("迭代次数: ${times.size}")
    println("平均耗时: ${avg / 1000} μs")
    println("最小耗时: ${min / 1000} μs")
    println("最大耗时: ${max / 1000} μs")
    println("P50: ${p50 / 1000} μs")
    println("P95: ${p95 / 1000} μs")
    println("P99: ${p99 / 1000} μs")
    println()
  }
}
