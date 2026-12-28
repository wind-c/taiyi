package com.wind.taiyi.utils

import com.wind.taiyi.codec.MqttPropertiesCodec
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttProperties.MqttPropertyType
import org.junit.jupiter.api.Test
import kotlin.system.measureNanoTime
import kotlin.system.measureTimeMillis

class MqttPropertiesCodecPerformanceTest {

  @Test
  fun testEncodingPerformance() {
    val properties = createComplexProperties()
    val warmupIterations = 10000
    val testIterations = 100000

    // Warmup phase
    repeat(warmupIterations) {
      MqttPropertiesCodec.encode(properties)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        MqttPropertiesCodec.encode(properties)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesCodec.encodeProperties", times)
  }

  @Test
  fun testDecodingPerformance() {
    val properties = createComplexProperties()
    val buffer = MqttPropertiesCodec.encode(properties)
    val warmupIterations = 10000
    val testIterations = 100000

    // Warmup phase
    repeat(warmupIterations) {
      MqttPropertiesCodec.decode(buffer, 0)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        MqttPropertiesCodec.decode(buffer, 0)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesCodec.decodeProperties", times)
  }

  @Test
  fun testRoundTripPerformance() {
    val properties = createComplexProperties()
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      val encoded = MqttPropertiesCodec.encode(properties)
      MqttPropertiesCodec.decode(encoded, 0)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        val encoded = MqttPropertiesCodec.encode(properties)
        MqttPropertiesCodec.decode(encoded, 0)
      }
      times.add(time)
    }

    printPerformanceStats("MqttPropertiesCodec Round Trip", times)
  }

  @Test
  fun testEncodingPerformance2() {
    val properties = createComplexProperties()
    val iterations = 10000

    val timeMs = measureTimeMillis {
      repeat(iterations) {
        MqttPropertiesCodec.encode(properties)
      }
    }

    println("编码 $iterations 次耗时: ${timeMs}ms")
    println("平均每次: ${timeMs.toDouble() / iterations}ms")
  }

  @Test
  fun testDecodingPerformance2() {
    val properties = createComplexProperties()
    val encoded = MqttPropertiesCodec.encode(properties)
    val iterations = 10000

    val timeMs = measureTimeMillis {
      repeat(iterations) {
        MqttPropertiesCodec.decode(encoded, 0)
      }
    }

    println("解码 $iterations 次耗时: ${timeMs}ms")
    println("平均每次: ${timeMs.toDouble() / iterations}ms")
  }

  @Test
  fun testRoundTripPerformance2() {
    val properties = createComplexProperties()
    val iterations = 10000

    val timeMs = measureTimeMillis {
      repeat(iterations) {
        val encoded = MqttPropertiesCodec.encode(properties)
        MqttPropertiesCodec.decode(encoded, 0)
      }
    }

    println("编码+解码 $iterations 次耗时: ${timeMs}ms")
    println("平均每次: ${timeMs.toDouble() / iterations}ms")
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
