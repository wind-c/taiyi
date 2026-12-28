package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.sql.SqlRule
import com.wind.taiyi.verticles.ruleengine.sql.SqlRuleCompiler
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import kotlin.system.measureTimeMillis

/**
 * 规则引擎性能测试
 */
class SqlRuleCompilePerformanceTest {

  private lateinit var compiler: SqlRuleCompiler
  private lateinit var parsedRule: SqlRule

  @BeforeEach
  fun setUp() {
    compiler = SqlRuleCompiler()

    val rule = RuleConfig(
        ruleId = "performance_test_rule",
        name = "性能测试规则",
        script = """
                SELECT clientid, topic,
                       payload_json.temp AS temperature,
                       payload_json.humidity AS humidity,
                       (payload_json.temp * 1.8 + 32) AS temp_fahrenheit,
                       (payload_json.temp + payload_json.humidity) / 2 AS avg_value
                FROM mqtt_events
                WHERE topic = 'sensor/temp'
                  AND payload_json.temp BETWEEN 20 AND 50
                  AND payload_json.humidity > 30
            """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1,
        conditionType = RuleConditionType.SQL
    )

    parsedRule = compiler.compile(rule)!!
  }

  @Test
  fun `测试规则编译性能`() {
    val rules = (1..100).map { i ->
        RuleConfig(
            ruleId = "perf_rule_$i",
            name = "性能测试规则$i",
            script = "SELECT clientid, payload_json.temp AS temp FROM mqtt_events WHERE topic = 'sensor/temp'",
            actionIds = emptyList(),
            enabled = true,
            priority = i,
            conditionType = RuleConditionType.SQL
        )
    }

    val compilationTime = measureTimeMillis {
      rules.forEach { rule ->
        compiler.compile(rule)
      }
    }

    println("编译100条规则耗时: ${compilationTime}ms")
    println("平均每条规则编译耗时: ${compilationTime / 100}ms")

    // 验证编译时间在合理范围内（比如每条规则不超过100ms）
    assertTrue(compilationTime < 10000, "规则编译时间过长")
  }

  @Test
  fun `测试规则评估性能`() {
    val testContext = JsonObject().apply {
      put("clientid", "perf_test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 35)
        put("humidity", 60)
      })
    }

    val evaluationCount = 10000
    val evaluationTime = measureTimeMillis {
      repeat(evaluationCount) {
        parsedRule.evaluate(testContext)
      }
    }

    println("评估${evaluationCount}次规则耗时: ${evaluationTime}ms")
    println("平均每次评估耗时: ${evaluationTime.toDouble() / evaluationCount}ms")

    // 验证评估性能（比如每次评估不超过1ms）
    val avgTimePerEvaluation = evaluationTime.toDouble() / evaluationCount
    assertTrue(avgTimePerEvaluation < 1.0, "规则评估时间过长: ${avgTimePerEvaluation}ms")
  }

  @Test
  fun `测试内存使用情况`() {
    val runtime = Runtime.getRuntime()

    // 记录初始内存
    runtime.gc()
    val initialMemory = runtime.totalMemory() - runtime.freeMemory()

    // 编译大量规则
    val rules = (1..1000).map { i ->
        RuleConfig(
            ruleId = "memory_test_rule_$i",
            name = "内存测试规则$i",
            script = """
                    SELECT clientid, topic, payload_json.temp AS temp,
                           (payload_json.temp + payload_json.humidity) AS calculated
                    FROM mqtt_events WHERE topic = 'sensor/temp' AND temp > 20
                """.trimIndent(),
            actionIds = emptyList(),
            enabled = true,
            priority = i,
            conditionType = RuleConditionType.SQL
        )
    }

    val compiledRules = rules.map { compiler.compile(it) }

    // 记录编译后内存
    runtime.gc()
    val afterCompilationMemory = runtime.totalMemory() - runtime.freeMemory()

    val memoryUsed = afterCompilationMemory - initialMemory
    val memoryPerRule = memoryUsed.toDouble() / compiledRules.size

    println("编译${compiledRules.size}条规则使用内存: ${memoryUsed / 1024}KB")
    println("平均每条规则占用内存: ${memoryPerRule}B")

    // 验证内存使用合理（宽松阈值，避免 JVM GC/对象布局差异造成误报）
    assertTrue(memoryPerRule < 32 * 1024, "规则内存占用过大: ${memoryPerRule}B")
  }

  @Test
  fun `测试并发评估性能`() {
    val testContext = JsonObject().apply {
      put("clientid", "concurrent_test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 30)
        put("humidity", 50)
      })
    }

    val threadCount = 10
    val evaluationsPerThread = 1000
    val threads = mutableListOf<Thread>()
    val results = mutableListOf<Long>()

    val concurrentTime = measureTimeMillis {
      repeat(threadCount) { threadIndex ->
        val thread = Thread {
          val threadTime = measureTimeMillis {
            repeat(evaluationsPerThread) {
              parsedRule.evaluate(testContext)
            }
          }
          synchronized(results) {
            results.add(threadTime)
          }
        }
        threads.add(thread)
        thread.start()
      }

      // 等待所有线程完成
      threads.forEach { it.join() }
    }

    val totalEvaluations = threadCount * evaluationsPerThread
    val avgThreadTime = results.average()

    println("并发评估${totalEvaluations}次规则耗时: ${concurrentTime}ms")
    println("平均每线程耗时: ${avgThreadTime}ms")
    println("并发效率提升: ${(evaluationsPerThread * threadCount * 1.0 / concurrentTime) * 1000} 评估/秒")

    // 验证并发性能
    assertTrue(concurrentTime < evaluationsPerThread * 1000, "并发性能未达到预期")
  }
}
