package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class AdvertisedEndpointsConfigTest {
    @Test
    fun `published host and mapped ports take precedence over listeners`() {
        val config = TaiyiConfig.fromJson(JsonObject().put("advertisedEndpoints", JsonObject()
            .put("host", "broker.example")
            .put("mqttTcpPort", 18831)
            .put("mqttWsPort", "18883")
            .put("apiPort", 18081)))

        assertEquals(JsonObject()
            .put("host", "broker.example")
            .put("mqttTcpPort", 18831)
            .put("mqttWsPort", 18883)
            .put("apiPort", 18081), config.advertisedEndpoints.resolve(config))
    }

    @Test
    fun `rejects wildcard addresses and out of range published ports`() {
        assertFailsWith<IllegalArgumentException> {
            TaiyiConfig.fromJson(JsonObject().put("advertisedEndpoints", JsonObject().put("host", "0.0.0.0")))
        }
        assertFailsWith<IllegalArgumentException> {
            TaiyiConfig.fromJson(JsonObject().put("advertisedEndpoints", JsonObject().put("host", "broker.example:1883")))
        }
        assertFailsWith<IllegalArgumentException> {
            TaiyiConfig.fromJson(JsonObject().put("advertisedEndpoints", JsonObject().put("host", "broker.example/path")))
        }
        assertFailsWith<IllegalArgumentException> {
            TaiyiConfig.fromJson(JsonObject().put("advertisedEndpoints", JsonObject().put("apiPort", 65536)))
        }
    }
}
