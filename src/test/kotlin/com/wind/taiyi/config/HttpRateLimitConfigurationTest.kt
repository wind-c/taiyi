package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class HttpRateLimitConfigurationTest {
    @Test
    fun `enabled rate limits reject fractional and overflowing integer values without narrowing`() {
        for (field in listOf("requestsPerSecond", "burstSize")) {
            for (value in listOf(1.5, 4_294_967_297L, Long.MAX_VALUE)) {
                val json = JsonObject().put("enabled", true).put("requestsPerSecond", 1).put("burstSize", 1)
                    .put(field, value)

                val result = runCatching { ApiConfig.fromJson(JsonObject().put("rateLimit", json)) }

                assertTrue(result.exceptionOrNull() is IllegalArgumentException,
                    "$field=$value must fail instead of being narrowed to a different valid quota")
                assertTrue(result.exceptionOrNull()?.message.orEmpty().contains(field),
                    "Configuration errors must identify the invalid rate-limit field")
            }
        }
    }
}
