package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.sql.SqlRuleCompiler
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * RuleEvaluator 性能测试
 */
class SqlRuleEvaluatorPerformanceTest {

  private lateinit var compiler: SqlRuleCompiler

  @BeforeEach
  fun setUp() {
    compiler = SqlRuleCompiler()
  }

  @Test
  fun `test simple expression performance`() {
    val rule = RuleConfig(
        ruleId = "simple_performance_rule",
        name = "简单表达式性能测试",
        script = """
                SELECT clientid,
                       topic,
                       payload_json.temp AS temperature,
                       payload_json.humidity AS humidity
                FROM mqtt_events
                WHERE topic = 'sensor/temp' AND payload_json.temp > 30
            """.trimIndent(),
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)!!

    // 预热 - 避免 JIT 编译影响
    repeat(100) {
      parsedRule.evaluate(JsonObject().apply {
        put("clientid", "test_client")
        put("topic", "sensor/temp")
        put("payload_json", JsonObject().apply {
          put("temp", 35)
          put("humidity", 70)
        })
      })
    }

    // 性能测试参数
    val iterations = 10000
    val context = JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 35)
        put("humidity", 70)
      })
    }

    // 执行性能测试
    val startTime = System.nanoTime()

    repeat(iterations) {
      val (matches, results) = parsedRule.evaluate(context)
      assertTrue(matches, "WHERE条件应该匹配")
      assertEquals(70, results!!["humidity"])
    }

    val endTime = System.nanoTime()
    val durationMs = (endTime - startTime) / 1_000_000
    val avgTimeUs = (endTime - startTime) / iterations / 1000

    println("性能测试结果:")
    println("总迭代次数: $iterations")
    println("总耗时: ${durationMs}ms")
    println("平均每次评估: ${avgTimeUs}μs")
    println("每秒处理能力: ${if (avgTimeUs > 0) 1000000 / avgTimeUs else 0} 次/秒")

    // 性能断言 - 确保平均执行时间在合理范围内
    assertTrue(avgTimeUs < 100, "平均执行时间应小于100μs，实际: ${avgTimeUs}μs")
  }

  @Test
  fun `test complex expression performance`() {
    val rule = RuleConfig(
        ruleId = "complex_performance_rule",
        name = "复杂表达式性能测试",
        script = """
                SELECT clientid,
                       payload_json.temp AS temperature,
                       (payload_json.temp + payload_json.humidity) AS temphum,
                       (payload_json.temp * 2) AS double_temp
                FROM mqtt_events
                WHERE topic = 'sensor/temp'
                  AND payload_json.temp > 30
                  AND payload_json.humidity BETWEEN 40 AND 80
            """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    val parsedRule = compiler.compile(rule)!!

    // 预热 - 避免 JIT 编译影响
    repeat(100) {
      parsedRule.evaluate(JsonObject().apply {
        put("clientid", "test_client")
        put("topic", "sensor/temp")
        put("payload_json", JsonObject().apply {
          put("temp", 35)
          put("humidity", 70)
        })
      })
    }

    // 性能测试参数
    val iterations = 10000
    val context = JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 35)
        put("humidity", 70)
      })
    }

    // 执行性能测试
    val startTime = System.nanoTime()

    repeat(iterations) {
      val (matches, results) = parsedRule.evaluate(context)
      assertTrue(matches, "WHERE条件应该匹配")
      assertEquals(70, results?.get("double_temp"))
    }

    val endTime = System.nanoTime()
    val durationMs = (endTime - startTime) / 1_000_000
    val avgTimeUs = (endTime - startTime) / iterations / 1000

    println("性能测试结果:")
    println("总迭代次数: $iterations")
    println("总耗时: ${durationMs}ms")
    println("平均每次评估: ${avgTimeUs}μs")
    println("每秒处理能力: ${if (avgTimeUs > 0) 1000000 / avgTimeUs else 0} 次/秒")

    // 性能断言 - 确保平均执行时间在合理范围内
    assertTrue(avgTimeUs < 100, "平均执行时间应小于100μs，实际: ${avgTimeUs}μs")
  }

  @Test
  fun `test performance with different data sizes`() {
    val rule = RuleConfig(
        ruleId = "scalability_rule",
        name = "可扩展性性能测试",
        script = """
                SELECT clientid,
                       payload_json.temp AS temperature,
                       payload_json.humidity,
                       (payload_json.temp + payload_json.humidity) AS temphum
                FROM mqtt_events
                WHERE topic = 'sensor/temp'
                  AND payload_json.temp > 30
                  AND payload_json.humidity BETWEEN 40 AND 80
            """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    val parsedRule = compiler.compile(rule)!!

    // 测试不同复杂度的数据
    val testCases = listOf(
      "简单数据" to JsonObject().apply {
        put("clientid", "test")
        put("topic", "sensor/temp")
        put("payload_json", JsonObject().apply {
          put("temp", 35)
          put("humidity", 70)
          put("pressure", 100)
        })
      },
      "复杂数据" to JsonObject().apply {
        put("clientid", "test_client_with_long_name")
        put("topic", "sensor/temp/with/deep/path")
        put("payload_json", JsonObject().apply {
          put("temp", 35)
          put("humidity", 70)
          put("pressure", 100)
          put("nested", JsonObject().apply {
            put("value1", 1)
            put("value2", 2)
            put("value3", 3)
          })
        })
      }
    )

    val iterations = 5000

    testCases.forEach { (name, context) ->
      val startTime = System.nanoTime()

      repeat(iterations) {
        parsedRule.evaluate(context)
      }

      val endTime = System.nanoTime()
      val avgTimeUs = (endTime - startTime) / iterations / 1000

      println("$name - 平均执行时间: ${avgTimeUs}μs")

      // 不同数据类型的性能要求
      val maxTimeUs = if (name == "简单数据") 50 else 100
      assertTrue(avgTimeUs < maxTimeUs, "$name 的平均执行时间应小于${maxTimeUs}μs")
    }
  }

  @Test
  fun `test concurrent performance`() {
    val rule = RuleConfig(
        ruleId = "concurrent_rule",
        name = "并发性能测试",
        script = "SELECT clientid, topic, payload_json.temp AS temperature FROM mqtt_events WHERE payload_json.temp > 20",
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    val parsedRule = compiler.compile(rule)!!

    val context = JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 25)
      })
    }

    val threadCount = 10
    val iterationsPerThread = 1000
    val threads = mutableListOf<Thread>()
    val results = mutableListOf<Long>()

    // 创建并启动多个线程
    repeat(threadCount) { threadIndex ->
      val thread = Thread {
        val startTime = System.nanoTime()

        repeat(iterationsPerThread) {
          val (matches, results) = parsedRule.evaluate(context)
          assertTrue(matches)
          assertEquals(25, results?.get("temperature"))
        }

        val endTime = System.nanoTime()
        synchronized(results) {
          results.add(endTime - startTime)
        }
      }
      threads.add(thread)
      thread.start()
    }

    // 等待所有线程完成
    threads.forEach { it.join() }

    // 计算统计数据
    val totalTime = results.sum()
    val avgTimePerThread = totalTime / threadCount / iterationsPerThread / 1000
    val totalOperations = threadCount * iterationsPerThread
    val totalThroughput = totalOperations * 1000.0 / (totalTime / 1_000_000)

    println("并发性能测试结果:")
    println("线程数: $threadCount")
    println("每线程迭代次数: $iterationsPerThread")
    println("总操作数: $totalOperations")
    println("平均每线程每次执行时间: ${avgTimePerThread}μs")
    println("总吞吐量: ${"%.2f".format(totalThroughput)} 操作/秒")

    assertTrue(avgTimePerThread < 200, "并发环境下平均执行时间应小于200μs")
  }
}
