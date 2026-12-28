package com.wind.taiyi.verticles.ruleengine.script

import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ScriptRuleCompilerTest {

    private val compiler = ScriptRuleCompiler()

    @Test
    fun testCompileIntegratedScript() {
        val config = RuleConfig(
            ruleId = "test",
            name = "Test Rule",
            actionIds = emptyList(),
            script = "topic == 'sensor/temp' && payload_json.temp > 30 ? " +
                    "tuple(true, seq.map('clientid', clientid, 'temp', payload_json.temp)) : " +
                    "tuple(false, nil)"
        )

        val rule = compiler.compile(config)!!
        assertNotNull(rule)

        val data = JsonObject().apply {
            put("clientid", "test_client")
            put("topic", "sensor/temp")
            put("payload_json", mapOf("temp" to 35))
        }

        val result = rule.evaluate(data)
        assertTrue(result.first)
        assertEquals("test_client", result.second!!["clientid"])
    }

    @Test
    fun testCompileWithoutTopicFilter() {
        val config = RuleConfig(
            ruleId = "test",
            name = "Test Rule",
            actionIds = emptyList(),
            script = "payload_json.temp > 30 ? tuple(true, seq.map('matched', true)) : tuple(false, nil)"
        )

        val rule = compiler.compile(config)!!
        assertNotNull(rule)

        val data = JsonObject().apply {
            put("payload_json", mapOf("temp" to 35))
        }

        val result = rule.evaluate(data)
        assertTrue(result.first)
        assertTrue(result.second!!["matched"] as Boolean)
    }

    @Test
    fun testInvalidScriptFormat() {
        val config = RuleConfig(
            ruleId = "test",
            name = "Test Rule",
            actionIds = emptyList(),
            script = ""
        )
        val rule = compiler.compile(config)
        assertNull(rule)
    }

    @Test
    fun testComplexExpression() {
        val config = RuleConfig(
            ruleId = "test",
            name = "Test Rule",
            actionIds = emptyList(),
            script = "topic == 'sensor/temp' && " +
                    "include(seq.list('temp', 'humidity'), payload_json.type) && " +
                    "payload_json.temp > 30 ? " +
                    "tuple(true, seq.map('result', 'all_conditions_met')) : " +
                    "tuple(false, nil)"
        )

        val rule = compiler.compile(config)!!

        val data = JsonObject().apply {
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 35)
                put("type", "temp")
            })
        }

        val result = rule.evaluate(data)
        assertTrue(result.first)
        assertEquals("all_conditions_met", result.second!!["result"])
    }

    @Test
    fun testFunctionDefinitionStyle() {
        // 使用 fn 关键字定义复杂逻辑函数
        val script = """  
            fn evaluate_sensor(topic, temp, humidity, type, num) {  
                let topic_match = topic == 'sensor/temp';  
                let temp_valid = temp > 30;  
                let type_valid = include(seq.list('temp', 'humidity', 'both'), type);  
                let num_valid = !include(seq.list(1, 2, 3), num);  
                let humidity_valid = humidity >= 40 && humidity <= 80;  
                  
                let all_valid = topic_match && temp_valid && type_valid && num_valid && humidity_valid;  
                  
                if all_valid {  
                    return tuple(true, seq.map(  
                        'clientid', clientid,  
                        'topic', topic,  
                        'temperature', temp,  
                        'temphum', temp + humidity,  
                        'double_temp', temp * 2,  
                        'type', type,  
                        'num', num  
                    ));  
                } else {  
                    return tuple(false, nil);  
                }  
            }  
              
            evaluate_sensor(topic, payload_json.temp, payload_json.humidity, payload_json.type, payload_json.num)  
        """

        val rule = RuleConfig(
            ruleId = "fn_style_rule",
            name = "函数定义风格测试",
            script = script,
            actionIds = emptyList()
        )

        val compiledRule = compiler.compile(rule)!!

        // 测试匹配情况
        val matchingData = JsonObject().apply {
            put("clientid", "test_client")
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 35)
                put("humidity", 70)
                put("type", "temp")
                put("num", 4)
            })
        }

        val result = compiledRule.evaluate(matchingData)
        assertTrue(result.first)
        assertNotNull(result.second)
        assertEquals(35, result.second!!["temperature"])
        assertEquals(105L, result.second!!["temphum"])
        assertEquals(70L, result.second!!["double_temp"])

        // 测试不匹配情况
        val nonMatchingData = JsonObject().apply {
            put("topic", "other/topic")
            put("payload_json", JsonObject().apply {
                put("temp", 25)
                put("humidity", 30)
                put("type", "invalid")
                put("num", 2)
            })
        }

        val result2 = compiledRule.evaluate(nonMatchingData)
        assertFalse(result2.first)
        assertNull(result2.second)
    }

    @Test
    fun testLambdaFunctionStyle() {
        val script = """  
            let evaluator = lambda(topic, temp, humidity, type, num) ->  
                let conditions = topic == 'sensor/temp' && temp > 30   
                               && include(seq.list('temp', 'humidity', 'both'), type)  
                               && !include(seq.list(1, 2, 3), num)  
                               && humidity >= 40 && humidity <= 80;  
                  
                conditions ? tuple(true, seq.map(  
                    'clientid', clientid,  
                    'topic', topic,  
                    'temperature', temp,  
                    'temphum', temp + humidity,  
                    'double_temp', temp * 2,  
                    'type', type,  
                    'num', num  
                )) : tuple(false, nil)  
            end;  
              
            evaluator(topic, payload_json.temp, payload_json.humidity, payload_json.type, payload_json.num)  
        """

        val rule = RuleConfig(
            ruleId = "lambda_style_rule",
            name = "Lambda函数风格测试",
            script = script,
            actionIds = emptyList()
        )

        val compiledRule = compiler.compile(rule)!!

        val matchingData = JsonObject().apply {
            put("clientid", "test_client")
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 35)
                put("humidity", 70)
                put("type", "temp")
                put("num", 4)
            })
        }

        val result = compiledRule.evaluate(matchingData)
        assertTrue(result.first)
        assertNotNull(result.second)
        assertEquals(35, result.second!!["temperature"])
        assertEquals(105L, result.second!!["temphum"])  // 修复：使用 Long 类型
        assertEquals(70L, result.second!!["double_temp"])
    }

    @Test
    fun testLambdaClosureStyle() {
        val script = """  
            let create_evaluator = lambda(min_temp) -> 
                lambda(max_humidity) ->    
                    lambda(topic, temp, humidity, type, num) ->    
                        let temp_ok = temp > min_temp;    
                        let humidity_ok = humidity < max_humidity;    
                        let type_ok = include(seq.list('temp', 'humidity'), type);
                        temp_ok && humidity_ok && type_ok ?     
                        tuple(true, seq.map('temp', temp, 'humidity', humidity)) :     
                        tuple(false, nil)    
                    end
                end
            end; 
                
            let evaluator = create_evaluator(30)(80);
            evaluator(topic, payload_json.temp, payload_json.humidity, payload_json.type, payload_json.num)  
        """

        val rule = RuleConfig(
            ruleId = "lambda_closure_rule",
            name = "Lambda闭包测试",
            script = script,
            actionIds = emptyList()
        )

        val compiledRule = compiler.compile(rule)!!

        val data = JsonObject().apply {
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 35)
                put("humidity", 70)
                put("type", "temp")
                put("num", 4)
            })
        }

        val result = compiledRule.evaluate(data)
        assertTrue(result.first)
        assertEquals(35, result.second!!["temp"])
        assertEquals(70, result.second!!["humidity"])
    }

    @Test
    fun testMultiLineScriptStyle() {
        // 使用多行脚本和变量逐步构建逻辑
        val script = """  
            let is_valid_topic = topic == 'sensor/temp';  
            let temp = payload_json.temp;  
            let humidity = payload_json.humidity;  
            let type = payload_json.type;  
            let num = payload_json.num;  
              
            let is_temp_valid = temp > 30;  
            let is_type_valid = include(seq.list('temp', 'humidity', 'both'), type);  
            let is_num_valid = !include(seq.list(1, 2, 3), num);  
            let is_humidity_valid = humidity >= 40 && humidity <= 80;  
              
            let all_conditions_met = is_valid_topic && is_temp_valid && is_type_valid   
                                   && is_num_valid && is_humidity_valid;  
              
            let calculated_temphum = temp + humidity;  
            let calculated_double_temp = temp * 2;  
              
            if all_conditions_met {  
                tuple(true, seq.map(  
                    'clientid', clientid,  
                    'topic', topic,  
                    'temperature', temp,  
                    'humidity', humidity,  
                    'temphum', calculated_temphum,  
                    'double_temp', calculated_double_temp,  
                    'type', type,  
                    'num', num,  
                    'validation', 'all_passed'  
                ))  
            } else {  
                tuple(false, nil)  
            }  
        """

        val rule = RuleConfig(
            ruleId = "multiline_script_rule",
            name = "多行脚本风格测试",
            script = script,
            actionIds = emptyList()
        )

        val compiledRule = compiler.compile(rule)!!

        val testData = JsonObject().apply {
            put("clientid", "multiline_client")
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 45)
                put("humidity", 55)
                put("type", "both")
                put("num", 7)
            })
        }

        val result = compiledRule.evaluate(testData)
        assertTrue(result.first)
        val output = result.second!!
        assertEquals("multiline_client", output["clientid"])
        assertEquals(45, output["temperature"])
        assertEquals(55, output["humidity"])
        assertEquals(100L, output["temphum"]) // 45 + 55
        assertEquals(90L, output["double_temp"]) // 45 * 2
        assertEquals("both", output["type"])
        assertEquals(7, output["num"])
        assertEquals("all_passed", output["validation"])
    }

    @Test
    fun testComplexCalculationScript() {
        val script = """  
            let calculate_score = lambda(base, multiplier, bonus) ->  
                let temp_score = base * multiplier;  
                let humidity_score = base + bonus;  
                let final_score = temp_score + humidity_score;  
                final_score  
            end;  
              
            let score = calculate_score(payload_json.temp, 2, payload_json.humidity);  
            score > 100 ? tuple(true, seq.map('score', score)) : tuple(false, nil)  
        """

        val rule = RuleConfig(
            ruleId = "complex_calc_rule",
            name = "复杂计算测试",
            script = script,
            actionIds = emptyList()
        )

        val compiledRule = compiler.compile(rule)!!

        val data = JsonObject().apply {
            put("payload_json", JsonObject().apply {
                put("temp", 35)
                put("humidity", 70)
            })
        }

        val result = compiledRule.evaluate(data)
        assertTrue(result.first)
        assertEquals(175L, result.second!!["score"])
    }

    @Test
    fun testExpressionStylePerformance() {
        val testData = JsonObject().apply {
            put("clientid", "perf_test")
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 35)
                put("humidity", 70)
                put("type", "temp")
                put("num", 4)
            })
        }

        // 测试三种表达方式的性能
        val fnScript = """  
            fn evaluate(topic, temp, humidity, type, num) {  
                let valid = topic == 'sensor/temp' && temp > 30 && humidity >= 40 && humidity <= 80;  
                valid ? tuple(true, seq.map('temp', temp)) : tuple(false, nil)  
            }  
            evaluate(topic, payload_json.temp, payload_json.humidity, payload_json.type, payload_json.num)  
        """

        val lambdaScript = """  
            let evaluate = lambda(topic, temp, humidity, type, num) -> 
                let valid = topic == 'sensor/temp' && temp > 30 && humidity >= 40 && humidity <= 80;  
                valid ? tuple(true, seq.map('temp', temp)) : tuple(false, nil)  
            end;  
            evaluate(topic, payload_json.temp, payload_json.humidity, payload_json.type, payload_json.num)  
        """

        val multilineScript = """  
            let valid = topic == 'sensor/temp' && payload_json.temp > 30   
                && payload_json.humidity >= 40 && payload_json.humidity <= 80;  
            valid ? tuple(true, seq.map('temp', payload_json.temp)) : tuple(false, nil)  
        """

        val scripts = listOf("fn" to fnScript, "lambda" to lambdaScript, "multiline" to multilineScript)
        val iterations = 1000

        scripts.forEach { (name, script) ->
            val rule = RuleConfig(
                ruleId = "${name}_perf_rule",
                name = "${name}性能测试",
                script = script,
                actionIds = emptyList()
            )

            val compiledRule = compiler.compile(rule)!!

            // 预热
            repeat(100) { compiledRule.evaluate(testData) }

            // 性能测试
            val startTime = System.nanoTime()
            repeat(iterations) {
                compiledRule.evaluate(testData)
            }
            val endTime = System.nanoTime()

            val avgTimeUs = (endTime - startTime) / iterations / 1000
            println("$name 表达方式平均执行时间: ${avgTimeUs}μs")
        }
    }

    @Test
    fun `sandbox blocks Java object instantiation and reflective class access`() {
        val maliciousScripts = listOf(
            "new java.io.File('/etc/passwd')",
            "new java.lang.ProcessBuilder('id')",
            "use java.lang.Runtime; Runtime.getRuntime()",
            "java.lang.System.exit(0)",
            "Runtime.getRuntime().exec('whoami')"
        )
        val sampleData = JsonObject().put("topic", "sensor/a").put("payload_json", JsonObject().put("temp", 10))

        for (script in maliciousScripts) {
            val rule = compiler.compile(
                RuleConfig(ruleId = "sec-rce", name = "Malicious", script = script, actionIds = emptyList())
            )
            if (rule != null) {
                val evaluated = rule.evaluate(sampleData)
                assertFalse(evaluated.first, "Malicious script must never match: $script")
                assertNull(evaluated.second, "Malicious script must never emit output: $script")
            }
        }
    }

    @Test
    fun `sandbox terminates infinite loops promptly via MAX_LOOP_COUNT`() {
        val loopScript = """
            let i = 0;
            while (true) {
                i = i + 1;
            }
            tuple(true, seq.map('i', i))
        """.trimIndent()
        val rule = compiler.compile(
            RuleConfig(ruleId = "sec-loop", name = "Infinite Loop", script = loopScript, actionIds = emptyList())
        )
        if (rule != null) {
            val start = System.nanoTime()
            val result = rule.evaluate(JsonObject().put("topic", "sensor/loop"))
            val elapsedMs = (System.nanoTime() - start) / 1_000_000L
            assertFalse(result.first, "Infinite loop script must abort and return false")
            assertNull(result.second)
            assertTrue(elapsedMs < 2_000L, "Loop guard must terminate promptly, took ${elapsedMs}ms")
        }
    }

    @Test
    fun `sandbox rejects oversized scripts`() {
        val hugeScript = "1 + " + "1 + ".repeat(20_000) + "1"
        val rule = compiler.compile(
            RuleConfig(ruleId = "sec-size", name = "Oversized", script = hugeScript, actionIds = emptyList())
        )
        assertNull(rule, "Oversized script exceeding max length must be rejected at compile time")
    }

}