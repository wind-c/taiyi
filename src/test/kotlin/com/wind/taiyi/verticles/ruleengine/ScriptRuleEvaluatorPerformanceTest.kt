package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.script.ScriptRuleCompiler
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * AviatorScript RuleEvaluator 性能测试
 */
class ScriptRuleEvaluatorPerformanceTest {

    private lateinit var compiler: ScriptRuleCompiler

    @BeforeEach
    fun setUp() {
        compiler = ScriptRuleCompiler()
    }

    @Test
    fun `test simple expression performance`() {
        val rule = RuleConfig(
            ruleId = "simple_performance_rule",
            name = "简单表达式性能测试",
            script = """  
            topic == 'sensor/temp' && payload_json.temp > 30 ?   
            tuple(true, seq.map('clientid', clientid, 'topic', topic, 'temperature', payload_json.temp, 'humidity', payload_json.humidity)) :   
            tuple(false, nil)  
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
            assertTrue(matches, "条件应该匹配")
            assertEquals(70, results!!["humidity"])
        }

        val endTime = System.nanoTime()
        val durationMs = (endTime - startTime) / 1_000_000
        val avgTimeUs = (endTime - startTime) / iterations / 1000

        println("性能测试结果:")
        println("总迭代次数: $iterations")
        println("总耗时: ${durationMs}ms")
        println("平均每次评估: ${avgTimeUs}μs")
        println("每秒处理能力: ${1000000 / avgTimeUs} 次/秒")

        // 性能断言 - AviatorScript 应该比 SQL 更快
        assertTrue(avgTimeUs < 50, "平均执行时间应小于50μs，实际: ${avgTimeUs}μs")
    }

    @Test
    fun `test complex expression performance`() {
        val rule = RuleConfig(
            ruleId = "complex_performance_rule",
            name = "复杂表达式性能测试",
            script = """  
                topic == 'sensor/temp' &&   
                payload_json.temp > 30 &&   
                payload_json.humidity >= 40 &&   
                payload_json.humidity <= 80 ?   
                tuple(true, seq.map(  
                    'clientid', clientid,   
                    'temperature', payload_json.temp,   
                    'temphum', payload_json.temp + payload_json.humidity,   
                    'double_temp', payload_json.temp * 2  
                )) :   
                tuple(false, nil)  
            """.trimIndent(),
            actionIds = emptyList(),
            enabled = true,
            priority = 1
        )

        val parsedRule = compiler.compile(rule)!!

        // 预热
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

        val iterations = 10000
        val context = JsonObject().apply {
            put("clientid", "test_client")
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 35)
                put("humidity", 70)
            })
        }

        val startTime = System.nanoTime()

        repeat(iterations) {
            val (matches, result) = parsedRule.evaluate(context)
            assertTrue(matches, "条件应该匹配")
            assertEquals(70L, result?.get("double_temp"))
        }

        val endTime = System.nanoTime()
        val durationMs = (endTime - startTime) / 1_000_000
        val avgTimeUs = (endTime - startTime) / iterations / 1000

        println("性能测试结果:")
        println("总迭代次数: $iterations")
        println("总耗时: ${durationMs}ms")
        println("平均每次评估: ${avgTimeUs}μs")
        println("每秒处理能力: ${1000000 / avgTimeUs} 次/秒")

        assertTrue(avgTimeUs < 80, "平均执行时间应小于80μs，实际: ${avgTimeUs}μs")
    }

    @Test
    fun `test performance with different data sizes`() {
        val rule = RuleConfig(
            ruleId = "scalability_rule",
            name = "可扩展性性能测试",
            script = """  
            topic == 'sensor/temp' &&   
            payload_json.temp > 30 &&   
            payload_json.humidity >= 40 &&   
            payload_json.humidity <= 80 ?   
            tuple(true, seq.map(  
                'clientid', clientid,   
                'temperature', payload_json.temp,   
                'humidity', payload_json.humidity,   
                'temphum', payload_json.temp + payload_json.humidity  
            )) :   
            tuple(false, nil)  
        """.trimIndent(),
            actionIds = emptyList(),
            enabled = true,
            priority = 1
        )

        val parsedRule = compiler.compile(rule)!!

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

            val maxTimeUs = if (name == "简单数据") 30 else 60
            assertTrue(avgTimeUs < maxTimeUs, "$name 的平均执行时间应小于${maxTimeUs}μs")
        }
    }

    @Test
    fun `test concurrent performance`() {
        val rule = RuleConfig(
            ruleId = "concurrent_rule",
            name = "并发性能测试",
            script = """  
                payload_json.temp > 20 ?   
                tuple(true, seq.map('clientid', clientid, 'topic', topic, 'temperature', payload_json.temp)) :   
                tuple(false, nil)  
            """.trimIndent(),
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

        threads.forEach { it.join() }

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

        assertTrue(avgTimePerThread < 100, "并发环境下平均执行时间应小于100μs")
    }

    @Test
    fun `test compilation performance`() {
        // 测试编译性能
        val scripts = listOf(
            "payload_json.temp > 30 ? tuple(true, seq.map('temp', payload_json.temp)) : tuple(false, nil)",
            "topic == 'sensor/temp' && payload_json.temp > 30 && include(seq.list('temp', 'humidity'), payload_json.type) ? tuple(true, seq.map('result', 'matched')) : tuple(false, nil)",
            "(payload_json.temp + payload_json.humidity) * 2 > 100 ? tuple(true, seq.map('calc', (payload_json.temp + payload_json.humidity) * 2)) : tuple(false, nil)"
        )

        val iterations = 1000

        // 先验证所有脚本都能编译成功，避免编译失败时性能测试空转
        scripts.forEach { script ->
            assertNotNull(
                compiler.compile(RuleConfig(ruleId = "validate", name = "Validate", script = script, actionIds = emptyList())),
                "script should compile: $script"
            )
        }

        val startTime = System.nanoTime()

        repeat(iterations) {
            scripts.forEach { script ->
                val rule = RuleConfig(
                    ruleId = "test",
                    name = "Test",
                    script = script,
                    actionIds = emptyList()
                )
                compiler.compile(rule)
            }
        }

        val endTime = System.nanoTime()
        val avgTimeUs = (endTime - startTime) / (iterations * scripts.size) / 1000

        println("编译性能测试结果:")
        println("总脚本数: ${scripts.size}")
        println("总编译次数: ${iterations * scripts.size}")
        println("平均每次编译时间: ${avgTimeUs}μs")

        assertTrue(avgTimeUs < 500, "平均编译时间应小于500μs，实际: ${avgTimeUs}μs")
    }
}