package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource

class BlockingTasksConfigTest {
    @Test
    fun `missing blocking task configuration uses finite defaults`() {
        val config = VertxConfig.fromJson(JsonObject())

        assertEquals(
            JsonObject().put("maxConcurrent", 16).put("maxQueued", 128),
            JsonObject.mapFrom(config).getJsonObject("blockingTasks")
        )
    }

    @Test
    fun `explicit blocking task configuration preserves capacity and a zero length queue`() {
        val limits = JsonObject().put("maxConcurrent", 3).put("maxQueued", 0)

        val config = VertxConfig.fromJson(JsonObject().put("blockingTasks", limits))

        assertEquals(limits, JsonObject.mapFrom(config).getJsonObject("blockingTasks"))
    }

    @ParameterizedTest
    @CsvSource("0,128,maxConcurrent", "-1,128,maxConcurrent", "16,-1,maxQueued")
    fun `invalid blocking task limits fail configuration validation`(
        maxConcurrent: Int,
        maxQueued: Int,
        invalidField: String
    ) {
        val config = configWithLimits(maxConcurrent, maxQueued)

        val result = ConfigValidator().validate(config)

        assertTrue(
            result.errors.any { it.contains("blockingTasks.$invalidField") },
            "Expected validation error for blockingTasks.$invalidField, got: ${result.errors}"
        )
    }

    @Test
    fun `positive concurrent capacity and no queue pass blocking task validation`() {
        val result = ConfigValidator().validate(configWithLimits(3, 0))

        assertFalse(result.errors.any { it.contains("blockingTasks") }, result.errors.toString())
    }

    @Test
    fun `concurrent capacity exceeding the worker pool produces a tuning warning`() {
        val result = ConfigValidator().validate(configWithLimits(21, 128))

        assertTrue(
            result.warnings.any { it.contains("blockingTasks.maxConcurrent") && it.contains("workerPoolSize") },
            "Expected a worker pool capacity warning, got: ${result.warnings}"
        )
    }

    private fun configWithLimits(maxConcurrent: Int, maxQueued: Int): TaiyiConfig = TaiyiConfig.fromJson(
        JsonObject().put("vertx", JsonObject()
            .put("workerPoolSize", 20)
            .put("blockingTasks", JsonObject()
                .put("maxConcurrent", maxConcurrent)
                .put("maxQueued", maxQueued)))
    )
}
