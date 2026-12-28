package com.wind.taiyi.verticles.api

import com.wind.taiyi.config.ApiConfig
import com.wind.taiyi.config.ConnectorTestPolicyConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.net.InetAddress

class ConnectorTargetValidatorTest {

    private val publicIp = InetAddress.getByName("93.184.216.34")
    private val loopbackIp = InetAddress.getByName("127.0.0.1")
    private val privateIp = InetAddress.getByName("10.20.30.40")
    private val metadataIp = InetAddress.getByName("169.254.169.254")
    private val cgnatIp = InetAddress.getByName("100.64.1.5")
    private val ulaIp = InetAddress.getByName("fd12:3456:789a::1")

    private fun resolver(map: Map<String, List<InetAddress>>): (String) -> List<InetAddress> = { host ->
        map[host.lowercase()] ?: listOf(InetAddress.getByName(host))
    }

    @Test
    fun `blocks cloud metadata endpoints even when private networks are allowed`() {
        val policy = ConnectorTestPolicyConfig(allowPrivateNetworks = true, allowedHosts = emptyList())
        val awsImds = ConnectorConfig("c1", "imds", ConnectorType.HTTP, mapOf("url" to "http://169.254.169.254/latest/meta-data/"))
        val gcpImds = ConnectorConfig("c2", "gcp", ConnectorType.HTTP, mapOf("url" to "http://metadata.google.internal/computeMetadata/v1/"))

        val awsResult = ConnectorTargetValidator.validate(awsImds, policy, resolver(mapOf("169.254.169.254" to listOf(metadataIp))))
        val gcpResult = ConnectorTargetValidator.validate(gcpImds, policy, resolver(mapOf("metadata.google.internal" to listOf(metadataIp))))

        assertFalse(awsResult.allowed, "Cloud metadata IP 169.254.169.254 must be blocked")
        assertFalse(gcpResult.allowed, "metadata.google.internal must be blocked")
    }

    @Test
    fun `blocks loopback private CGNAT and IPv6 ULA addresses when allowPrivateNetworks is false`() {
        val policy = ConnectorTestPolicyConfig(allowPrivateNetworks = false, allowedHosts = emptyList())
        val res = resolver(
            mapOf(
                "localhost" to listOf(loopbackIp),
                "internal.corp" to listOf(privateIp),
                "cgnat.host" to listOf(cgnatIp),
                "ula.host" to listOf(ulaIp),
                "public.example.com" to listOf(publicIp)
            )
        )

        assertFalse(ConnectorTargetValidator.validate(
            ConnectorConfig("c1", "lo", ConnectorType.HTTP, mapOf("url" to "http://localhost:8082/ready")), policy, res
        ).allowed)
        assertFalse(ConnectorTargetValidator.validate(
            ConnectorConfig("c2", "priv", ConnectorType.MYSQL, mapOf("url" to "jdbc:mysql://internal.corp:3306/app")), policy, res
        ).allowed)
        assertFalse(ConnectorTargetValidator.validate(
            ConnectorConfig("c3", "cgnat", ConnectorType.REDIS, mapOf("host" to "cgnat.host", "port" to "6379")), policy, res
        ).allowed)
        assertFalse(ConnectorTargetValidator.validate(
            ConnectorConfig("c4", "ula", ConnectorType.NATS, mapOf("servers" to "nats://ula.host:4222")), policy, res
        ).allowed)
        assertTrue(ConnectorTargetValidator.validate(
            ConnectorConfig("c5", "pub", ConnectorType.HTTP, mapOf("url" to "https://public.example.com/hook")), policy, res
        ).allowed)
    }

    @Test
    fun `enforces explicit allowlist with exact host wildcard domain and CIDR matching`() {
        val policy = ConnectorTestPolicyConfig(
            allowPrivateNetworks = false,
            allowedHosts = listOf("kafka.internal", "*.prod.svc.local", "10.20.0.0/16")
        )
        val res = resolver(
            mapOf(
                "kafka.internal" to listOf(InetAddress.getByName("192.168.10.5")),
                "db.prod.svc.local" to listOf(InetAddress.getByName("172.16.0.9")),
                "app.staging.svc.local" to listOf(publicIp),
                "cidr-host" to listOf(privateIp), // 10.20.30.40 inside 10.20.0.0/16
                "other-cidr" to listOf(InetAddress.getByName("10.21.0.1"))
            )
        )

        assertTrue(ConnectorTargetValidator.validate(
            ConnectorConfig("k1", "kafka", ConnectorType.KAFKA_PRODUCER, mapOf("bootstrapServers" to "kafka.internal:9092,db.prod.svc.local:9092")),
            policy, res
        ).allowed)
        assertTrue(ConnectorTargetValidator.validate(
            ConnectorConfig("d1", "cidr", ConnectorType.POSTGRESQL, mapOf("url" to "jdbc:postgresql://cidr-host:5432/taiyi")),
            policy, res
        ).allowed)
        assertFalse(ConnectorTargetValidator.validate(
            ConnectorConfig("b1", "blocked-domain", ConnectorType.HTTP, mapOf("url" to "https://app.staging.svc.local/api")),
            policy, res
        ).allowed)
        assertFalse(ConnectorTargetValidator.validate(
            ConnectorConfig("b2", "blocked-cidr", ConnectorType.REDIS, mapOf("host" to "other-cidr")),
            policy, res
        ).allowed)
        // Mixed list with one disallowed broker must fail as a whole
        assertFalse(ConnectorTargetValidator.validate(
            ConnectorConfig("b3", "mixed", ConnectorType.KAFKA_PRODUCER, mapOf("bootstrapServers" to "kafka.internal:9092,other-cidr:9092")),
            policy, res
        ).allowed)
    }

    @Test
    fun `parses connectorTestPolicy from ApiConfig json`() {
        val apiConfig = ApiConfig.fromJson(
            JsonObject().put(
                "connectorTestPolicy",
                JsonObject()
                    .put("allowPrivateNetworks", false)
                    .put("allowedHosts", JsonArray().add("*.trusted.local").add("10.0.0.0/8"))
            )
        )

        assertFalse(apiConfig.connectorTestPolicy.allowPrivateNetworks)
        assertEquals(listOf("*.trusted.local", "10.0.0.0/8"), apiConfig.connectorTestPolicy.allowedHosts)
    }
}
