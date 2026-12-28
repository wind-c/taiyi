package com.wind.taiyi.utils

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.utils.MqttPropertyWrapper.addUserProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleBinaryProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleIntegerProp
import com.wind.taiyi.utils.MqttPropertyWrapper.setSingleStringProp
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.junit.jupiter.api.Test
import kotlin.system.measureNanoTime
import kotlin.system.measureTimeMillis

class MqttMessageJsonPerformanceTest {

  // Test data based on your provided JSON
  private val testJsonObject = JsonObject("""
      {
        "messageId" : 16875,
        "qosLevel" : 1,
        "isDup" : false,
        "isRetain" : true,
        "topicName" : "testtopic/c2",
        "payload" : "ewogICJtc2ciOiAi5pON5pu5MjHmk43mm7kyMeaTjeabuTIx5pON5pu5MjHmk43mm7kyMSIKfQ"
      }
    """.trimIndent())

  private val testJsonObjectWithProperties = JsonObject("""
      {
        "messageId" : 16875,
        "qosLevel" : 1,
        "isDup" : false,
        "isRetain" : true,
        "topicName" : "testtopic/c2",
        "payload" : "ewogICJtc2ciOiAi5pON5pu5MjHmk43mm7kyMeaTjeabuTIx5pON5pu5MjHmk43mm7kyMSIKfQ",
        "properties" : [ {
          "id" : 1,
          "val" : 0
        }, {
          "id" : 9,
          "val" : "MTIz"
        }, {
          "id" : 38,
          "key" : "a",
          "val" : "1"
        }, {
          "id" : 38,
          "key" : "b",
          "val" : "2"
        } ]
      }
    """.trimIndent())

  // Create test MqttPublishMessage similar to the pattern in MqttServerBadClientTest
  private fun createTestMqttPublishMessage(): MqttPublishMessage {
    val payload = Buffer.buffer("操作21操作21操作21操作21操作21")
    return MqttPublishMessage.create(
      16875,
      MqttQoS.AT_LEAST_ONCE,
      false,
      true,
      "testtopic/c2",
      payload
    )
  }

  private fun createTestMqttPublishMessageWithProperties(): MqttPublishMessage {
    val payload = Buffer.buffer("操作21操作21操作21操作21操作21")
    val properties = MqttProperties().apply {
      addUserProp("a", "1")
      addUserProp("b", "2")
      setSingleIntegerProp(MqttPropertyWrapper.MqttPropType.PUBLICATION_EXPIRY_INTERVAL, 2000)
      setSingleStringProp(MqttPropertyWrapper.MqttPropType.TOPIC_ALIAS, "1")
      setSingleStringProp(MqttPropertyWrapper.MqttPropType.RESPONSE_TOPIC, "a/b/c")
      setSingleBinaryProp(MqttPropertyWrapper.MqttPropType.CORRELATION_DATA, byteArrayOf(1,2,3))
    }
    return MqttPublishMessage.create(
      16875,
      MqttQoS.AT_LEAST_ONCE,
      false,
      true,
      "testtopic/c2",
      payload,
      properties
    )
  }

  @Test
  fun `test publishMessageToJsonObject performance`() {
    val message = createTestMqttPublishMessage()
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      publishMessageToJsonObject(message)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        publishMessageToJsonObject(message)
      }
      times.add(time)
    }

    printPerformanceStats("publishMessageToJsonObject", times)
  }

  @Test
  fun `test publishMessageToJsonObjectWithProperties performance`() {
    val message = createTestMqttPublishMessageWithProperties()
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      publishMessageToJsonObject(message)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        publishMessageToJsonObject(message)
      }
      times.add(time)
    }

    printPerformanceStats("publishMessageToJsonObject", times)
  }

  @Test
  fun `test jsonObjectToPublishMessage performance`() {
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      jsonObjectToPublishMessage(testJsonObject)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        jsonObjectToPublishMessage(testJsonObject)
      }
      times.add(time)
    }

    printPerformanceStats("jsonObjectToPublishMessage", times)
  }

  @Test
  fun `test jsonObjectToPublishMessageWithProperties performance`() {
    val warmupIterations = 1000
    val testIterations = 10000

    // Warmup phase
    repeat(warmupIterations) {
      jsonObjectToPublishMessage(testJsonObjectWithProperties)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        jsonObjectToPublishMessage(testJsonObjectWithProperties)
      }
      times.add(time)
    }

    printPerformanceStats("jsonObjectToPublishMessage", times)
  }

  @Test
  fun `test round trip conversion performance`() {
    val message = createTestMqttPublishMessage()
    val warmupIterations = 500
    val testIterations = 5000

    // Warmup phase
    repeat(warmupIterations) {
      val json = publishMessageToJsonObject(message)
      jsonObjectToPublishMessage(json)
    }

    // Performance measurement
    val times = mutableListOf<Long>()
    repeat(testIterations) {
      val time = measureNanoTime {
        val json = publishMessageToJsonObject(message)
        jsonObjectToPublishMessage(json)
      }
      times.add(time)
    }

    printPerformanceStats("round trip conversion", times)
  }

  @Test
  fun `test bulk conversion performance`() {
    val messages = (1..1000).map { createTestMqttPublishMessage() }
    val jsonObjects = (1..1000).map { testJsonObject }

    // Test bulk message to JSON conversion
    val messageToJsonTime = measureTimeMillis {
      messages.forEach { publishMessageToJsonObject(it) }
    }

    // Test bulk JSON to message conversion
    val jsonToMessageTime = measureTimeMillis {
      jsonObjects.forEach { jsonObjectToPublishMessage(it) }
    }

    println("Bulk Performance Results:")
    println("1000 messages to JSON: ${messageToJsonTime}ms (${messageToJsonTime.toDouble()/1000}ms per message)")
    println("1000 JSON to messages: ${jsonToMessageTime}ms (${jsonToMessageTime.toDouble()/1000}ms per message)")
  }

  @Test
  fun `test memory usage during conversion`() {
    val runtime = Runtime.getRuntime()
    val message = createTestMqttPublishMessage()

    // Force garbage collection before test
    System.gc()
    val memoryBefore = runtime.totalMemory() - runtime.freeMemory()

    // Perform many conversions
    repeat(10000) {
      val json = publishMessageToJsonObject(message)
      jsonObjectToPublishMessage(json)
    }

    System.gc()
    val memoryAfter = runtime.totalMemory() - runtime.freeMemory()
    val memoryUsed = memoryAfter - memoryBefore

    println("Memory Usage Test:")
    println("Memory before: ${memoryBefore / 1024 / 1024}MB")
    println("Memory after: ${memoryAfter / 1024 / 1024}MB")
    println("Memory used: ${memoryUsed / 1024 / 1024}MB")
    println("Memory per conversion: ${memoryUsed / 10000} bytes")
  }

  private fun printPerformanceStats(operationName: String, times: List<Long>) {
    val sortedTimes = times.sorted()
    val average = times.average()
    val median = sortedTimes[sortedTimes.size / 2]
    val p95 = sortedTimes[(sortedTimes.size * 0.95).toInt()]
    val p99 = sortedTimes[(sortedTimes.size * 0.99).toInt()]
    val min = sortedTimes.first()
    val max = sortedTimes.last()

    println("Performance Results for $operationName:")
    println("  Average: ${average / 1000}μs")
    println("  Median:  ${median / 1000}μs")
    println("  Min:     ${min / 1000}μs")
    println("  Max:     ${max / 1000}μs")
    println("  P95:     ${p95 / 1000}μs")
    println("  P99:     ${p99 / 1000}μs")
    println("  Total iterations: ${times.size}")
    println()
  }

  // Your wrapper methods under test
  private fun publishMessageToJsonObject(message: MqttPublishMessage): JsonObject {
    return JsonPublishMessage.from(message).toJson()
  }

  private fun jsonObjectToPublishMessage(jsonObject: JsonObject): MqttPublishMessage {
    return JsonPublishMessage(jsonObject).toMqttPublishMessage()
  }
}
