package com.wind.taiyi.verticles.api

import com.wind.taiyi.config.ConnectorTestPolicyConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import java.net.Inet4Address
import java.net.Inet6Address
import java.net.InetAddress
import java.net.URI
import java.util.Locale

data class TargetValidationResult(
    val allowed: Boolean,
    val reason: String? = null
)

/**
 * Validates outbound connector test targets against SSRF and configured host allowlists.
 */
object ConnectorTargetValidator {

    private val TARGET_PARAM_KEYS = listOf(
        "url", "brokerUrl", "broker", "uri", "endpoint", "serviceUrl",
        "servers", "bootstrapServers", "bootstrap.servers",
        "host", "hosts", "namesrvAddr", "addresses"
    )

    private val BLOCKED_METADATA_HOSTS = setOf(
        "metadata.google.internal",
        "metadata",
        "instance-data"
    )

    fun validate(
        connector: ConnectorConfig,
        policy: ConnectorTestPolicyConfig,
        hostResolver: (String) -> List<InetAddress> = { host -> InetAddress.getAllByName(host).toList() }
    ): TargetValidationResult {
        val hosts = extractTargetHosts(connector.configParams)
        if (hosts.isEmpty()) {
            return TargetValidationResult(
                allowed = false,
                reason = "No target host found in connector configuration"
            )
        }

        val allowRules = policy.allowedHosts.map { it.trim().lowercase(Locale.ROOT) }.filter { it.isNotEmpty() }

        for (rawHost in hosts) {
            val host = rawHost.trim().lowercase(Locale.ROOT).trimEnd('.')
            if (host.isEmpty()) {
                return TargetValidationResult(false, "Empty target host in connector configuration")
            }

            val addresses = try {
                hostResolver(host)
            } catch (e: Exception) {
                return TargetValidationResult(false, "Failed to resolve target host '$host': ${e.message}")
            }
            if (addresses.isEmpty()) {
                return TargetValidationResult(false, "Target host '$host' resolved to no addresses")
            }

            val explicitlyAllowed = allowRules.isNotEmpty() && matchesAnyRule(host, addresses, allowRules)

            // Cloud metadata and link-local endpoints are always blocked unless explicitly allowlisted
            if (!explicitlyAllowed) {
                if (host in BLOCKED_METADATA_HOSTS) {
                    return TargetValidationResult(false, "Target host '$host' is a blocked metadata endpoint")
                }
                for (addr in addresses) {
                    if (isAlwaysBlockedAddress(addr)) {
                        return TargetValidationResult(
                            false,
                            "Target host '$host' resolves to blocked link-local/metadata address ${addr.hostAddress}"
                        )
                    }
                }
            }

            if (allowRules.isNotEmpty()) {
                if (!explicitlyAllowed) {
                    return TargetValidationResult(
                        false,
                        "Target host '$host' is not permitted by connectorTestPolicy.allowedHosts"
                    )
                }
            } else if (!policy.allowPrivateNetworks) {
                for (addr in addresses) {
                    if (isPrivateOrSpecialAddress(addr)) {
                        return TargetValidationResult(
                            false,
                            "Target host '$host' resolves to restricted private/loopback address ${addr.hostAddress}"
                        )
                    }
                }
            }
        }

        return TargetValidationResult(allowed = true)
    }

    internal fun extractTargetHosts(configParams: Map<String, String>): List<String> {
        val extracted = linkedSetOf<String>()
        for ((key, rawValue) in configParams) {
            if (TARGET_PARAM_KEYS.none { it.equals(key, ignoreCase = true) }) continue
            val value = rawValue.trim()
            if (value.isEmpty()) continue
            extractHostsFromValue(value, extracted)
        }
        return extracted.toList()
    }

    private fun extractHostsFromValue(value: String, out: MutableSet<String>) {
        // Handle JDBC URLs such as jdbc:mysql://host:3306/db or jdbc:postgresql://h1:5432,h2:5432/db
        val normalized = if (value.startsWith("jdbc:", ignoreCase = true)) {
            val afterPrefix = value.substring(5)
            val schemeIdx = afterPrefix.indexOf("://")
            if (schemeIdx >= 0) "tcp://" + afterPrefix.substring(schemeIdx + 3) else afterPrefix
        } else {
            value
        }

        // Split comma- or semicolon-separated broker lists (Kafka, NATS, RocketMQ, Pulsar)
        val segments = normalized.split(',', ';').map { it.trim() }.filter { it.isNotEmpty() }
        for (segment in segments) {
            val host = parseSingleHost(segment)
            if (!host.isNullOrBlank()) {
                out.add(host)
            }
        }
    }

    private fun parseSingleHost(segment: String): String? {
        val candidate = if ("://" in segment) segment else "tcp://$segment"
        val parsed = runCatching { URI(candidate) }.getOrNull()
        val uriHost = parsed?.host
        if (!uriHost.isNullOrBlank()) {
            return uriHost.removePrefix("[").removeSuffix("]")
        }
        // Fallback for IPv6 or bare host:port
        val noPath = segment.substringBefore('/').substringBefore('?')
        return when {
            noPath.startsWith("[") -> noPath.substringAfter("[").substringBefore("]")
            noPath.count { it == ':' } == 1 -> noPath.substringBefore(':')
            else -> noPath
        }.takeIf { it.isNotBlank() }
    }

    private fun isAlwaysBlockedAddress(addr: InetAddress): Boolean {
        if (addr.isLinkLocalAddress || addr.isAnyLocalAddress) return true
        val bytes = addr.address
        // 169.254.0.0/16 (AWS/GCP/Azure IMDS)
        if (addr is Inet4Address && (bytes[0].toInt() and 0xFF) == 169 && (bytes[1].toInt() and 0xFF) == 254) {
            return true
        }
        return false
    }

    private fun isPrivateOrSpecialAddress(addr: InetAddress): Boolean {
        if (addr.isLoopbackAddress || addr.isSiteLocalAddress || addr.isLinkLocalAddress ||
            addr.isAnyLocalAddress || addr.isMulticastAddress
        ) {
            return true
        }
        val bytes = addr.address
        if (addr is Inet4Address) {
            val b0 = bytes[0].toInt() and 0xFF
            val b1 = bytes[1].toInt() and 0xFF
            // CGNAT 100.64.0.0/10
            if (b0 == 100 && b1 in 64..127) return true
            // 0.0.0.0/8
            if (b0 == 0) return true
        } else if (addr is Inet6Address) {
            val b0 = bytes[0].toInt() and 0xFF
            // IPv6 ULA fc00::/7
            if ((b0 and 0xFE) == 0xFC) return true
        }
        return false
    }

    private fun matchesAnyRule(host: String, addresses: List<InetAddress>, rules: List<String>): Boolean {
        for (rule in rules) {
            when {
                '/' in rule -> {
                    if (addresses.all { matchesCidr(it, rule) }) return true
                }
                rule.startsWith("*.") -> {
                    val suffix = rule.substring(1) // ".domain.com"
                    if (host.endsWith(suffix) && host.length > suffix.length) return true
                }
                else -> {
                    if (host == rule) return true
                    // Allow matching literal IP rule against resolved addresses
                    if (addresses.all { it.hostAddress.equals(rule, ignoreCase = true) }) return true
                }
            }
        }
        return false
    }

    private fun matchesCidr(address: InetAddress, cidr: String): Boolean {
        val parts = cidr.split('/', limit = 2)
        if (parts.size != 2) return false
        val prefixLen = parts[1].toIntOrNull() ?: return false
        val network = runCatching { InetAddress.getByName(parts[0]) }.getOrNull() ?: return false
        val addrBytes = address.address
        val netBytes = network.address
        if (addrBytes.size != netBytes.size) return false
        val maxBits = addrBytes.size * 8
        if (prefixLen !in 0..maxBits) return false

        val fullBytes = prefixLen / 8
        val remBits = prefixLen % 8
        for (i in 0 until fullBytes) {
            if (addrBytes[i] != netBytes[i]) return false
        }
        if (remBits > 0) {
            val mask = (0xFF shl (8 - remBits)) and 0xFF
            if ((addrBytes[fullBytes].toInt() and mask) != (netBytes[fullBytes].toInt() and mask)) {
                return false
            }
        }
        return true
    }
}
