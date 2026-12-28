package com.wind.taiyi.config

import com.wind.taiyi.common.MqttDefaults
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

/**
 * MQTT 服务端配置解析测试。
 *
 * 覆盖 TCP 缓冲等新增参数的默认值与覆盖行为。
 */
class MqttServerConfigTest {

    @Test
    fun `should use default tcp buffer sizes when not configured`() {
        val config = MqttServerConfig.fromJson(JsonObject())

        assertEquals(MqttDefaults.TCP_RECEIVE_BUFFER_SIZE, config.tcp.receiveBufferSize)
        assertEquals(MqttDefaults.TCP_SEND_BUFFER_SIZE, config.tcp.sendBufferSize)
    }

    @Test
    fun `should allow overriding tcp buffer sizes`() {
        val config = MqttServerConfig.fromJson(
            JsonObject().put("tcp", JsonObject()
                .put("receiveBufferSize", 512 * 1024)
                .put("sendBufferSize", 1024 * 1024))
        )

        assertEquals(512 * 1024, config.tcp.receiveBufferSize)
        assertEquals(1024 * 1024, config.tcp.sendBufferSize)
    }

    @Test
    fun `should support disabling tcp buffer override with negative value`() {
        val config = MqttServerConfig.fromJson(
            JsonObject().put("tcp", JsonObject()
                .put("receiveBufferSize", -1)
                .put("sendBufferSize", -1))
        )

        assertEquals(-1, config.tcp.receiveBufferSize)
        assertEquals(-1, config.tcp.sendBufferSize)
    }
}
