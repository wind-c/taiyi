package com.wind.taiyi.verticles.ruleengine.script

import com.googlecode.aviator.AviatorEvaluator
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class ScriptEvaluatorTest {

    @Test
    fun testEvaluateWithIntegratedExpression() {
        val expression = AviatorEvaluator.compile(
            "topic == 'sensor/temp' && payload_json.temp > 30 ? " +
                    "tuple(true, seq.map('clientid', clientid, 'temperature', payload_json.temp)) : " +
                    "tuple(false, nil)"
        )

        val evaluator = ScriptExprEvaluator(expression)

        val data = JsonObject().apply {
            put("clientid", "test_client")
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 35)
            })
        }

        val result = evaluator.evaluate(data)
        assertTrue(result.first)
        assertNotNull(result.second)
        assertEquals("test_client", result.second!!["clientid"])
        assertEquals(35, result.second!!["temperature"])
    }

    @Test
    fun testEvaluateWithFalseCondition() {
        val expression = AviatorEvaluator.compile(
            "topic == 'sensor/temp' && payload_json.temp > 30 ? " +
                    "tuple(true, seq.map('result', 'matched')) : " +
                    "tuple(false, nil)"
        )

        val evaluator = ScriptExprEvaluator(expression)

        val data = JsonObject().apply {
            put("topic", "sensor/temp")
            put("payload_json", JsonObject().apply {
                put("temp", 25) // temp < 30
            })
        }

        val result = evaluator.evaluate(data)
        assertFalse(result.first)
        assertNull(result.second)
    }

    @Test
    fun testBackwardCompatibility() {
        // 测试旧版本只返回 boolean 的表达式
        val expression = AviatorEvaluator.compile("payload_json.temp > 30")
        val evaluator = ScriptExprEvaluator(expression)

        val data = JsonObject().apply {
            put("payload_json", mapOf("temp" to 35))
        }

        val result = evaluator.evaluate(data)
        assertTrue(result.first)
        assertNull(result.second) // 旧版本不返回 map
    }

    @Test
    fun testNestedJsonObjectHandling() {
        val expression = AviatorEvaluator.compile(
            "payload_json.temp > 30 ? tuple(true, seq.map('temp', payload_json.temp)) : tuple(false, nil)"
        )

        val evaluator = ScriptExprEvaluator(expression)

        val data = JsonObject().apply {
            put("payload_json", JsonObject().apply {
                put("temp", 35)
            })
        }

        val result = evaluator.evaluate(data)
        assertTrue(result.first)
        assertEquals(35, result.second!!["temp"])
    }

}