package com.wind.taiyi.storage.ignite

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.wind.taiyi.config.IgniteConfig
import com.wind.taiyi.storage.OfflineSessionImportReceipt
import com.wind.taiyi.storage.OfflineSessionImportEvidence
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.internal.IgniteNodeAttributes
import java.net.InetAddress
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat

/**
 * Inspects existing user caches without starting a broker. A native client still changes topology,
 * system metadata and its local work directory. Its code performs reads; it is not a read-only account.
 * Receipt coverage does not prove payload fidelity, a frozen source, writer isolation or COMPLETE.
 */
object SessionImportInspection {
    private val options = setOf("--config", "--receipts", "--node-id", "--work-dir", "--report")
    private val mapper = ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
    private val sha256 = Regex("[0-9a-f]{64}")

    @JvmStatic
    fun main(args: Array<String>) {
        run(args)
    }

    fun run(args: Array<String>): JsonObject {
        require(args.size == 11 && args[0] == "inspect") {
            "Usage: inspect --config FILE --receipts FILE --node-id ID --work-dir DIR --report NEW_FILE"
        }
        val values = linkedMapOf<String, String>()
        args.drop(1).chunked(2).forEach { (option, value) ->
            require(option in options && value.isNotBlank() && values.putIfAbsent(option, value) == null) {
                "Unknown, duplicate or empty inspect option: $option"
            }
        }
        require(values.keys == options) { "Inspect requires every option exactly once" }
        val report = Path.of(values.getValue("--report")).toAbsolutePath().normalize()
        require(!Files.exists(report, LinkOption.NOFOLLOW_LINKS)) { "Report already exists: $report" }
        require(Files.isDirectory(report.parent)) { "Report parent must be an existing directory" }

        val manifestBytes = readBounded(Path.of(values.getValue("--receipts")), 16 * 1024 * 1024)
        val receipts = readReceipts(parse(manifestBytes))
        val profile = readProfile(parse(readBounded(Path.of(values.getValue("--config")), 1024 * 1024)))
        val configuration = IgniteConfigurator.createMaintenanceClientConfiguration(profile,
            values.getValue("--node-id"), Path.of(values.getValue("--work-dir")))
        val result = Ignition.start(configuration).use { ignite ->
            check(ignite.cluster().localNode().isClient) { "Inspect requires a native client node" }
            val topology = ignite.cluster().topologyVersion()
            val servers = ignite.cluster().forServers().nodes().toList()
            check(servers.isNotEmpty()) { "Inspect requires an existing server" }
            check(ignite.cluster().state() == ClusterState.ACTIVE) { "Inspect requires an active cluster" }
            servers.forEach { node ->
                val authentication = node.attribute<Any>(IgniteNodeAttributes.ATTR_AUTHENTICATION_ENABLED)
                check(authentication == null || authentication == false) {
                    "Native Ignite authentication is not supported by this maintenance client"
                }
            }
            val inventory = IgniteOwnedSessionStorage.inspectOfflineImportInventory(ignite, receipts)
            check(inventory.topologyVersion == topology) { "Inspect topology changed while capturing servers" }
            JsonObject().put("scope", "physical-coverage-only")
                .put("manifestSha256", HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(manifestBytes)))
                .put("receiptDigest", OfflineSessionImportEvidence.receiptDigest(receipts))
                .put("inventoryDigest", OfflineSessionImportEvidence.inventoryDigest(inventory))
                .put("topologyVersion", inventory.topologyVersion)
                .put("servers", JsonArray(servers.sortedBy { it.id().toString() }.map { node ->
                    JsonObject().put("nodeId", node.id().toString()).put("consistentId", node.consistentId().toString())
                }))
                .put("counts", JsonObject().put("headers", inventory.headers).put("subscriptions", inventory.subscriptions)
                    .put("inbound", inventory.inbound).put("outbound", inventory.outbound).put("cleanup", 0L).put("wills", 0L))
        }
        // Publish only after the physical client close succeeds; diagnostics may use stdout.
        val temporary = Files.createTempFile(report.parent, ".taiyi-session-inspect-", ".tmp")
        try {
            Files.writeString(temporary, result.encodePrettily(), Charsets.UTF_8)
            Files.move(temporary, report)
        } catch (failure: Throwable) {
            runCatching { Files.deleteIfExists(temporary) }.onFailure { if (it !== failure) failure.addSuppressed(it) }
            throw failure
        }
        return result
    }

    private fun readBounded(path: Path, limit: Int): ByteArray = Files.newInputStream(path).use { input ->
        input.readNBytes(limit + 1).also { require(it.size <= limit) { "Inspect input exceeds $limit bytes" } }
    }

    private fun parse(bytes: ByteArray): JsonNode = try {
        mapper.factory.createParser(bytes).use { parser ->
            val result = mapper.readTree<JsonNode>(parser)
            require(result != null && result.isObject && parser.nextToken() == null) {
                "Inspect input must contain exactly one JSON object"
            }
            result
        }
    } catch (failure: JsonProcessingException) {
        throw IllegalArgumentException("Invalid inspect JSON", failure)
    }

    private fun exactFields(node: JsonNode, fields: Set<String>) {
        require(node.isObject && node.fieldNames().asSequence().toSet() == fields) { "Invalid inspect object fields" }
    }

    private fun text(node: JsonNode?, name: String): String {
        require(node != null && node.isTextual) { "$name must be a string" }
        return node.textValue()
    }

    private fun readReceipts(root: JsonNode): Map<String, OfflineSessionImportReceipt> {
        exactFields(root, setOf("format", "receipts"))
        require(root["format"].isInt && root["format"].intValue() == 1) { "Unsupported receipt manifest format" }
        val entries = root["receipts"]
        require(entries.isArray) { "Manifest receipts must be an array" }
        val receipts = linkedMapOf<String, OfflineSessionImportReceipt>()
        entries.forEach { entry ->
            exactFields(entry, setOf("clientId", "importId", "sourceDigest", "dataDigest"))
            val clientId = text(entry["clientId"], "clientId")
            val importId = text(entry["importId"], "importId")
            val source = text(entry["sourceDigest"], "sourceDigest")
            val data = text(entry["dataDigest"], "dataDigest")
            require(clientId.isNotBlank() && importId.isNotBlank()) { "Receipt identities must not be blank" }
            require(sha256.matches(source) && sha256.matches(data)) { "Receipt digests must be lowercase SHA-256 hex" }
            require(receipts.putIfAbsent(clientId, OfflineSessionImportReceipt(importId, source, data)) == null) {
                "Duplicate receipt clientId"
            }
        }
        return receipts
    }

    private fun readProfile(root: JsonNode): IgniteConfig {
        val fields = setOf("instanceName", "clientMode", "peerClassLoadingEnabled", "metricsLogFrequency",
            "authenticationEnabled", "discoverySpi", "communicationSpi", "dataStorageConfiguration", "cacheConfiguration")
        require(root.fieldNames().asSequence().all { it in fields }) { "Unknown Ignite profile field" }
        listOf("clientMode", "peerClassLoadingEnabled", "authenticationEnabled").forEach { name ->
            require(!root.has(name) || root[name].isBoolean) { "$name must be boolean" }
        }
        require(!root.has("instanceName") || root["instanceName"].isTextual) { "instanceName must be a string" }
        require(!root.has("metricsLogFrequency") || root["metricsLogFrequency"].isIntegralNumber &&
            root["metricsLogFrequency"].canConvertToLong() && root["metricsLogFrequency"].longValue() >= 0) {
            "metricsLogFrequency must be a nonnegative Long"
        }
        listOf("communicationSpi", "dataStorageConfiguration", "cacheConfiguration").forEach { name ->
            require(!root.has(name) || root[name].isObject) { "$name must be an object" }
        }
        val discovery = root["discoverySpi"]
        require(discovery != null && discovery.isObject) { "Maintenance requires explicit VM discovery addresses" }
        exactFields(discovery, setOf("type", "ipAddresses"))
        require(text(discovery["type"], "discovery type") == "VM") { "Maintenance requires VM discovery" }
        val addresses = discovery["ipAddresses"]
        require(addresses.isArray && addresses.size() > 0) { "Maintenance requires nonempty discovery addresses" }
        addresses.forEach { address -> validateAddress(text(address, "discovery address")) }
        return IgniteConfig.fromJson(JsonObject(root.toString()))
    }

    private fun validateAddress(address: String) {
        val match = Regex("(\\[[0-9A-Fa-f:.]+]|[A-Za-z0-9][A-Za-z0-9.-]*):([0-9]{1,5})").matchEntire(address)
        require(match != null && match.groupValues[2].toInt() in 1..65535) {
            "Discovery addresses require an explicit host and port"
        }
        val host = match.groupValues[1]
        if (host.startsWith("[")) {
            require(':' in host) { "Bracketed discovery hosts must be IPv6 literals" }
            val literal = runCatching { InetAddress.getByName(host.substring(1, host.length - 1)) }.getOrNull()
            require(literal != null && !literal.isAnyLocalAddress) { "Invalid or wildcard discovery address" }
        } else if (host.all { it.isDigit() || it == '.' }) {
            val parts = host.split('.')
            require(parts.size == 4 && parts.all { value ->
                val octet = value.toIntOrNull()
                octet != null && octet in 0..255
            } && parts.any { it.toInt() != 0 }) {
                "Invalid or wildcard discovery address"
            }
        } else {
            val label = Regex("[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
            require(host.length <= 253 && host.removeSuffix(".").split('.').all { label.matches(it) }) {
                "Invalid discovery hostname"
            }
        }
    }
}
