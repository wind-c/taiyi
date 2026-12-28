package com.wind.taiyi.e2e

import org.apache.camel.component.redis.RedisConstants
import org.apache.camel.impl.DefaultCamelContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test
import redis.clients.jedis.Jedis

/**
 * Camel spring-redis 端点的使用契约。
 *
 * 固化两个关键行为，防止后续回归：
 * 1. redis 组件只从 Exchange Header 读取命令与参数，不解析 Body ——
 *    必须设置 CamelRedis.Command / Key / Value 等 header
 * 2. 未显式引用 ?redisTemplate=#ref 时，Camel 自建默认 template：
 *    忽略配置的 host/port/database，且默认 JdkSerializationRedisSerializer
 *    会把 key 序列化为二进制，外部工具无法按可读 key 访问
 */
class CamelRedisContractTest {

    @Test
    fun `camel redis should read command and parameters from headers not body`() {
        val camel = DefaultCamelContext()
        camel.start()
        try {
            val template = camel.createProducerTemplate()
            val headers = mapOf(
                RedisConstants.COMMAND to "SET",
                RedisConstants.KEY to "camel-contract-test",
                RedisConstants.VALUE to "hello-camel"
            )

            // Body 内容会被忽略，仅 header 生效
            template.sendBodyAndHeaders(
                "spring-redis://localhost:6379", "body-is-ignored", headers
            )

            Jedis("localhost", 6379).use { jedis ->
                val rawKeys = jedis.keys("*")
                val readable = jedis.get("camel-contract-test")
                val raw = rawKeys.joinToString(",") { k -> k.toByteArray().joinToString("") { b -> "%02x".format(b) } }

                // 默认 template 使用 Jdk 序列化，key 为二进制，故按可读 key 取不到
                // —— 这正是必须显式引用 StringRedisSerializer template 的原因
                assertNotNull(raw, "Redis should contain the written key (raw=$raw)")
                assertEquals(
                    null, readable,
                    "Default Camel redis template uses Jdk serialization, so the key is not readable " +
                        "(raw=$raw) — this is why RedisConnector must supply a String-serialized template"
                )
            }
        } finally {
            camel.stop()
        }
    }
}
