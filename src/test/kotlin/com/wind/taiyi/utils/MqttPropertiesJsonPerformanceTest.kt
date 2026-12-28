package com.wind.taiyi.utils

import com.wind.taiyi.codec.MqttPropertiesJson
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType
import org.junit.jupiter.api.Test
import kotlin.system.measureNanoTime

class MqttPropertiesJsonPerformanceTest {

  @Test
  fun testEncodingPerformance() {
    val properties = createComplexProperties()
    val warmupIterations = 10000
    val testIterations = 100000

    // Warmup phase
    repeat(warmupIterations) {
      MqttPropertiesJson.toJson(properties)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        MqttPropertiesJson.toJson(properties)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesJson.propertiesToJson", times)
  }

  @Test
  fun testDecodingPerformance() {
    val properties = createComplexProperties()
    val jsonArray = MqttPropertiesJson.toJson(properties)
    val warmupIterations = 10000
    val testIterations = 100000

    // Warmup phase
    repeat(warmupIterations) {
      MqttPropertiesJson.fromJson(jsonArray)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        MqttPropertiesJson.fromJson(jsonArray)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesJson.propertiesFromJson", times)
  }

  @Test
  fun testRoundTripPerformance() {
    val properties = createComplexProperties()
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      val jsonArray = MqttPropertiesJson.toJson(properties)
      MqttPropertiesJson.fromJson(jsonArray)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        val jsonArray = MqttPropertiesJson.toJson(properties)
        MqttPropertiesJson.fromJson(jsonArray)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesJson Round Trip", times)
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
