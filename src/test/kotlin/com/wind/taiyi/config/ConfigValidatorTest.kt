package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class ConfigValidatorTest {
    @ParameterizedTest
    @ValueSource(strings = ["", "mqtt", "//host/mqtt", "/mqtt?token=value", "/mqtt#fragment", "/mqtt path",
        "/mqtt\npath", "/mqtt\u007f", "/设备", "/mqtt%zz"])
    fun `validate rejects WebSocket targets that are not ASCII raw paths`(path: String) {
        val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject()
            .put("websocket", JsonObject().put("path", path))))

        val result = ConfigValidator().validate(config)

        assertTrue(result.errors.any { it.contains("mqtt.websocket.path") },
            "Invalid raw path must identify its configuration field, got: ${result.errors}")
    }

    @ParameterizedTest
    @ValueSource(strings = ["/", "/secure-mqtt", "/mqtt/", "/a//b", "/mqtt:ws", "/m%71tt", "/%E8%AE%BE%E5%A4%87"])
    fun `validate accepts literal and encoded WebSocket raw paths`(path: String) {
        val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject()
            .put("websocket", JsonObject().put("path", path))))

        val result = ConfigValidator().validate(config)

        assertTrue(result.isValid, "Valid raw path must remain usable, got: ${result.errors}")
    }

    @ParameterizedTest
    @ValueSource(ints = [0, -1])
    fun `validate rejects nonpositive MQTT connection capacity`(maxConnections: Int) {
        val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject().put("maxConnections", maxConnections)))

        assertTrue(ConfigValidator().validate(config).errors.any { it.contains("maxConnections") })
    }

    @ParameterizedTest
    @ValueSource(ints = [-1, 65_536])
    fun `validate rejects Topic Alias Maximum outside the unsigned two-byte range`(maximum: Int) {
        val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject().put("maxTopicAlias", maximum)))

        assertTrue(ConfigValidator().validate(config).errors.any { it.contains("mqtt.maxTopicAlias") })
    }

    @ParameterizedTest
    @ValueSource(ints = [0, 65_535])
    fun `validate accepts both Topic Alias Maximum boundaries`(maximum: Int) {
        val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject().put("maxTopicAlias", maximum)))

        assertTrue(ConfigValidator().validate(config).isValid)
    }

    @ParameterizedTest
    @ValueSource(strings = ["connectionTimeout", "maxReceivePending", "subscriptionQuota"])
    fun `validate rejects nonpositive MQTT capacity limits`(field: String) {
        for (value in listOf(0, -1)) {
            val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject()
                .put("tcp", JsonObject().put("port", 1883))
                .put("websocket", JsonObject().put("port", 8883))
                .put(field, value)))

            val errors = ConfigValidator().validate(config).errors

            assertTrue(errors.any { it.contains("mqtt.$field") },
                "Expected mqtt.$field validation error for $value, got: $errors")
        }
    }

    @Test
    fun `validate rejects invalid enabled MQTT rate limit capacities`() {
        for ((rateLimit, field) in listOf(
            JsonObject().put("enabled", true).put("maxMessagesPerSecond", 0) to "maxMessagesPerSecond",
            JsonObject().put("enabled", true).put("rejectThreshold", -1) to "rejectThreshold"
        )) {
            val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject()
                .put("tcp", JsonObject().put("port", 1883))
                .put("websocket", JsonObject().put("port", 8883))
                .put("rateLimit", rateLimit)))

            val errors = ConfigValidator().validate(config).errors

            assertTrue(errors.any { it.contains("mqtt.rateLimit.$field") }, "Got: $errors")
        }
    }

    @Test
    fun `validate rejects MQTT receive maximum above the two-byte protocol limit`() {
        val config = TaiyiConfig.fromJson(validConfigJson().put("mqtt", JsonObject()
            .put("tcp", JsonObject().put("port", 1883))
            .put("websocket", JsonObject().put("port", 8883))
            .put("maxReceivePending", 65_536)))

        val errors = ConfigValidator().validate(config).errors

        assertTrue(errors.any { it.contains("mqtt.maxReceivePending") }, "Got: $errors")
    }

    @ParameterizedTest
    @ValueSource(strings = ["map", "json"])
    fun `validate rejects invalid configured user roles with the precise field path`(entryType: String) {
        val values = mapOf("username" to "configured-user", "password" to "configured-password",
            "roles" to listOf("Admin"))
        val entry = if (entryType == "json") JsonObject(values) else values
        val provider = AuthProviderConfig("memory", mapOf("users" to listOf(entry)))
        val base = TaiyiConfig.fromJson(validConfigJson())
        val config = base.copy(security = base.security.copy(authentication = AuthenticationConfig(listOf(provider))))

        val result = ConfigValidator().validate(config)

        assertTrue(result.errors.any {
            it.contains("security.authentication.providers[0].config.users[0].roles")
        }, "Expected a configured user roles error with its field path, got: ${result.errors}")
    }

    @ParameterizedTest
    @ValueSource(strings = ["map", "json"])
    fun `validate permits absent empty and explicit configured roles`(entryType: String) {
        for (roles in listOf(null, emptyList<String>(), listOf("admin", "sensor-client", "reader_2"))) {
            val values = mutableMapOf<String, Any>("username" to "configured-user", "password" to "configured-password")
            if (roles != null) values["roles"] = roles
            val entry = if (entryType == "json") JsonObject(values) else values
            val base = TaiyiConfig.fromJson(validConfigJson())
            val provider = AuthProviderConfig("memory", mapOf("users" to listOf(entry)))
            val config = base.copy(security = base.security.copy(authentication = AuthenticationConfig(listOf(provider))))

            val result = ConfigValidator().validate(config)

            assertTrue(result.isValid, "Expected valid configured roles, got: ${result.errors}")
        }
    }

    @Test
    fun `validate should report services sharing the same port`() {
        val config = TaiyiConfig.fromJson(
            validConfigJson()
                .put("mqtt", JsonObject()
                    .put("tcp", JsonObject().put("port", 8080)))
        )

        val result = ConfigValidator().validate(config)

        assertTrue(
            result.errors.any {
                it.contains("Port conflict") &&
                    it.contains("8080") &&
                    it.contains("MQTT TCP") &&
                    it.contains("API")
            },
            "Expected MQTT TCP and API port conflict, got: ${result.errors}"
        )
    }

    @Test
    fun `validate should not report port conflict when service ports differ`() {
        val result = ConfigValidator().validate(TaiyiConfig.fromJson(validConfigJson()))

        assertFalse(
            result.errors.any { it.contains("Port conflict") },
            "Expected no port conflict, got: ${result.errors}"
        )
    }

    private fun validConfigJson(): JsonObject {
        return JsonObject()
            .put("api", JsonObject()
                .put("port", 8080)
                .put("jwt", JsonObject().put("secret", "a".repeat(32))))
            .put("mqtt", JsonObject()
                .put("tcp", JsonObject().put("port", 1883))
                .put("websocket", JsonObject().put("port", 8883)))
            .put("metrics", JsonObject().put("port", 9090))
            .put("vertx", JsonObject()
                .put("cluster", JsonObject().put("enabled", true))
                .put("eventBus", JsonObject().put("port", 5701)))
    }

    @Test
    fun `validate should reject wal segment size below Ignite minimum`() {
        val config = TaiyiConfig.fromJson(
            validConfigJson()
                .put("igniteCluster", JsonObject()
                    .put("instanceName", "test")
                    .put("dataStorageConfiguration", JsonObject()
                        .put("walSegmentSize", 1024)
                        .put("defaultDataRegionConfiguration", JsonObject()
                            .put("name", "default")
                            .put("initialSize", 1024L)
                            .put("maxSize", 2048L))))
        )

        val result = ConfigValidator().validate(config)

        assertTrue(
            result.errors.any { it.contains("WAL segment size") },
            "Expected WAL segment size validation error, got: ${result.errors}"
        )
    }

    @Test
    fun `validate should reject wal segments count below Ignite minimum`() {
        val config = TaiyiConfig.fromJson(
            validConfigJson()
                .put("igniteCluster", JsonObject()
                    .put("instanceName", "test")
                    .put("dataStorageConfiguration", JsonObject()
                        .put("walSegments", 1)
                        .put("defaultDataRegionConfiguration", JsonObject()
                            .put("name", "default")
                            .put("initialSize", 1024L)
                            .put("maxSize", 2048L))))
        )

        val result = ConfigValidator().validate(config)

        assertTrue(
            result.errors.any { it.contains("WAL segments") },
            "Expected WAL segments validation error, got: ${result.errors}"
        )
    }

    @Test
    fun `validate should reject wal none for persistent storage`() {
        val config = TaiyiConfig.fromJson(
            validConfigJson()
                .put("igniteCluster", JsonObject()
                    .put("instanceName", "test")
                    .put("dataStorageConfiguration", JsonObject()
                        .put("walMode", "NONE")
                        .put("defaultDataRegionConfiguration", JsonObject()
                            .put("name", "default")
                            .put("initialSize", 1024L)
                            .put("maxSize", 2048L)
                            .put("persistenceEnabled", true))))
        )

        val result = ConfigValidator().validate(config)

        assertTrue(
            result.errors.any { it.contains("WAL mode") && it.contains("persistent") },
            "Expected persistent WAL mode validation error, got: ${result.errors}"
        )
    }

    @Test
    fun `validate should accept valid wal tuning`() {
        val config = TaiyiConfig.fromJson(
            validConfigJson()
                .put("igniteCluster", JsonObject()
                    .put("instanceName", "test")
                    .put("dataStorageConfiguration", JsonObject()
                        .put("walSegmentSize", 16 * 1024 * 1024)
                        .put("walSegments", 4)
                        .put("walMode", "LOG_ONLY")
                        .put("maxWalArchiveSize", 128 * 1024 * 1024L)
                        .put("defaultDataRegionConfiguration", JsonObject()
                            .put("name", "default")
                            .put("initialSize", 1024L)
                            .put("maxSize", 2048L))))
        )

        val result = ConfigValidator().validate(config)

        assertFalse(
            result.errors.any { it.contains("WAL") },
            "Expected no WAL validation errors, got: ${result.errors}"
        )
    }
}
