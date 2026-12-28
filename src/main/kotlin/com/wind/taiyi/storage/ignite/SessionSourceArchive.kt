package com.wind.taiyi.storage.ignite

import com.fasterxml.jackson.core.JsonGenerator
import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.core.StreamReadConstraints
import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import io.vertx.core.json.JsonObject
import java.io.ByteArrayInputStream
import java.io.IOException
import java.io.InputStreamReader
import java.io.OutputStream
import java.nio.charset.CodingErrorAction
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.security.DigestOutputStream
import java.security.MessageDigest
import java.util.Base64
import java.util.HexFormat

/**
 * A bounded, offline envelope for declared source fields and supporting evidence bytes.
 * Type names and writer/schema identities are opaque data: no archived class is instantiated.
 * A coherent archive, even with an externally supplied hash, does not prove an immutable complete
 * cut, writer isolation, actual close/Will provenance or migration admission. IMPORT is a proposal.
 */
object SessionSourceArchive {
    private const val MAX_BYTES = 32 * 1024 * 1024
    private const val MAX_TOKENS = 250_000
    private const val MAX_DEPTH = 32
    private val sha256 = Regex("[0-9a-f]{64}")
    private val commit = Regex("[0-9a-f]{40}")
    private val decimalLong = Regex("0|-?[1-9][0-9]*")
    private val roles = setOf("CLIENTS", "SESSIONS", "SUBSCRIPTIONS", "INFLIGHT_MESSAGES")
    private val evidenceKinds = setOf("WRITER", "CATALOG", "IMMUTABLE_CUT", "WRITER_ISOLATION", "PROTOCOL",
        "EXPIRY", "CLOSE", "WILL", "DIRECTION", "SUBSCRIPTION_IDENTIFIER", "DISPOSITION")
    private val primitiveTags = mapOf("byte" to "i8", "short" to "i16", "int" to "i32", "long" to "i64",
        "boolean" to "bool", "bool" to "bool", "char" to "char", "float" to "f32", "double" to "f64")
    private val options = setOf("--archive", "--sha256", "--report")
    private val mapper = ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).apply {
        factory.setStreamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(MAX_DEPTH)
            .maxStringLength(MAX_BYTES).maxNumberLength(32).build())
    }
    private val jsonObjectType = object : TypeReference<Map<String, Any?>>() {}

    /**
     * A source-side proposal for one client. It binds the declared record and
     * evidence references to the archive bytes, but does not normalize values
     * or authorize importing them into V2 storage.
     */
    data class ProposedImportBinding(
        val archiveSha256: String,
        val writerCommit: String,
        val writerArtifactSha256: String,
        val schemaId: String,
        val cutId: String,
        val clientId: String,
        val sourceRecordIds: List<String>,
        val evidenceIds: List<String>
    )

    /** Writes the validated bytes unchanged and returns their hash; existing files are preserved. */
    fun write(path: Path, content: ByteArray): String {
        val target = newTarget(path)
        require(content.size <= MAX_BYTES) { "Source archive exceeds $MAX_BYTES bytes" }
        val snapshot = content.copyOf()
        parseAndValidate(snapshot)
        publish(target, snapshot)
        return digest(snapshot)
    }

    /** Reads declared structure, without normalizing records or authorizing any import. */
    fun read(path: Path, expectedSha256: String): JsonObject =
        JsonObject(mapper.convertValue(load(path, expectedSha256), jsonObjectType))

    fun inspect(path: Path, expectedSha256: String): JsonObject {
        val root = load(path, expectedSha256)
        val caches = root["caches"]
        return JsonObject().put("scope", "structural-integrity-only").put("archiveSha256", expectedSha256)
            .put("recordsSha256", canonicalDigest(caches))
            .put("counts", JsonObject().put("caches", caches.size().toLong())
                .put("records", caches.sumOf { it["records"].size().toLong() })
                .put("clients", root["clients"].size().toLong()).put("evidence", root["evidence"].size().toLong()))
    }

    /**
     * Extracts only the declared source disposition for one IMPORT client.
     * The returned binding is provenance metadata, not a trusted import plan.
     */
    fun proposedImportBinding(path: Path, expectedSha256: String, clientId: String): ProposedImportBinding {
        require(clientId.isNotBlank()) { "Source client id must not be blank" }
        val root = load(path, expectedSha256)
        val source = root["source"]
        val client = array(root["clients"], "clients").firstOrNull {
            text(it["clientId"], "client disposition") == clientId
        } ?: error("Source archive has no disposition for client $clientId")
        require(text(client["action"], "client action") == "IMPORT") {
            "Source archive does not propose IMPORT for client $clientId"
        }
        return ProposedImportBinding(
            archiveSha256 = expectedSha256,
            writerCommit = text(source["writerCommit"], "writer commit"),
            writerArtifactSha256 = text(source["writerArtifactSha256"], "writer artifact hash"),
            schemaId = text(source["schemaId"], "source schema"),
            cutId = text(source["cutId"], "source cut"),
            clientId = clientId,
            sourceRecordIds = references(client["records"], "source records"),
            evidenceIds = references(client["evidence"], "client evidence")
        )
    }

    fun run(args: Array<String>): JsonObject {
        require(args.size == 7 && args[0] == "inspect-archive") {
            "Usage: inspect-archive --archive FILE --sha256 HEX --report NEW_FILE"
        }
        val values = linkedMapOf<String, String>()
        args.drop(1).chunked(2).forEach { (option, value) ->
            require(option in options && value.isNotBlank() && values.putIfAbsent(option, value) == null) {
                "Unknown, duplicate or empty archive option: $option"
            }
        }
        require(values.keys == options) { "Archive inspection requires every option exactly once" }
        val report = newTarget(Path.of(values.getValue("--report")))
        val result = inspect(Path.of(values.getValue("--archive")), values.getValue("--sha256"))
        publish(report, result.encodePrettily().toByteArray(Charsets.UTF_8))
        return result
    }

    @JvmStatic
    fun main(args: Array<String>) { run(args) }

    private fun newTarget(path: Path): Path = path.toAbsolutePath().normalize().also {
        require(!Files.exists(it, LinkOption.NOFOLLOW_LINKS)) { "Archive output already exists: $it" }
        require(Files.isDirectory(it.parent)) { "Archive output parent must be an existing directory" }
    }

    private fun publish(target: Path, content: ByteArray) {
        val temporary = Files.createTempFile(target.parent, ".taiyi-session-archive-", ".tmp")
        try {
            Files.newOutputStream(temporary).use { it.write(content) }
            Files.move(temporary, target)
        } catch (failure: Throwable) {
            runCatching { Files.deleteIfExists(temporary) }.onFailure { if (it !== failure) failure.addSuppressed(it) }
            throw failure
        }
    }

    private fun load(path: Path, expectedSha256: String): JsonNode {
        require(sha256.matches(expectedSha256)) { "Archive hash must be lowercase SHA-256 hex" }
        val bytes = Files.newInputStream(path).use { input ->
            input.readNBytes(MAX_BYTES + 1).also { require(it.size <= MAX_BYTES) { "Source archive exceeds $MAX_BYTES bytes" } }
        }
        require(digest(bytes) == expectedSha256) { "Source archive SHA-256 does not match" }
        return parseAndValidate(bytes)
    }

    private fun reader(bytes: ByteArray) = InputStreamReader(ByteArrayInputStream(bytes),
        Charsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT))

    private fun parseAndValidate(bytes: ByteArray): JsonNode {
        val root = try {
            // Count before constructing a tree; a small-byte JSON can contain millions of nodes.
            reader(bytes).use { input -> mapper.factory.createParser(input).use { parser ->
                var tokens = 0
                var depth = 0
                while (true) {
                    val token = parser.nextToken() ?: break
                    require(++tokens <= MAX_TOKENS) { "Source archive exceeds the $MAX_TOKENS token limit" }
                    if (token == JsonToken.START_ARRAY || token == JsonToken.START_OBJECT) {
                        require(++depth <= MAX_DEPTH) { "Source archive exceeds the $MAX_DEPTH depth limit" }
                    } else if (token == JsonToken.END_ARRAY || token == JsonToken.END_OBJECT) depth--
                    if (token == JsonToken.VALUE_STRING || token == JsonToken.FIELD_NAME) {
                        require(wellFormedUnicode(parser.text)) { "Source archive contains malformed Unicode" }
                    }
                }
            } }
            reader(bytes).use { input -> mapper.factory.createParser(input).use { parser ->
                val parsed = mapper.readTree<JsonNode>(parser)
                require(parsed != null && parsed.isObject && parser.nextToken() == null) {
                    "Source archive must contain exactly one JSON object"
                }
                parsed
            } }
        } catch (failure: IOException) {
            throw IllegalArgumentException("Invalid UTF-8 source archive JSON", failure)
        }
        validate(root)
        return root
    }

    private fun validate(root: JsonNode) {
        fields(root, setOf("format", "source", "evidence", "caches", "clients"))
        require(root["format"].isInt && root["format"].intValue() == 1) { "Unsupported source archive format" }
        val evidence = linkedMapOf<String, String>()
        array(root["evidence"], "evidence").forEach { entry ->
            fields(entry, setOf("id", "kind", "sha256", "bytes"))
            val id = text(entry["id"], "evidence id")
            val kind = text(entry["kind"], "evidence kind")
            require(kind in evidenceKinds && evidence.putIfAbsent(id, kind) == null) { "Unknown or duplicate archive evidence" }
            val expected = text(entry["sha256"], "evidence hash")
            require(sha256.matches(expected) && digest(binary(entry["bytes"])) == expected) { "Evidence SHA-256 does not match" }
        }
        val usedEvidence = hashSetOf<String>()
        fun evidenceReferences(node: JsonNode): List<String> = references(node, "evidence").also { ids ->
            require(ids.all { it in evidence }) { "Archive references missing evidence" }
            usedEvidence.addAll(ids)
        }
        val source = root["source"]
        fields(source, setOf("writerCommit", "writerArtifactSha256", "schemaId", "cutId", "evidence"))
        require(commit.matches(text(source["writerCommit"], "writer commit")) &&
            sha256.matches(text(source["writerArtifactSha256"], "writer artifact hash"))) { "Invalid declared source writer identity" }
        text(source["schemaId"], "source schema")
        text(source["cutId"], "source cut")
        val sourceEvidence = evidenceReferences(source["evidence"])
        require(sourceEvidence.isNotEmpty() && sourceEvidence.any { evidence[it] == "IMMUTABLE_CUT" }) {
            "Source archive must reference declared immutable-cut evidence"
        }

        val foundRoles = hashSetOf<String>()
        val names = hashSetOf<String>()
        val recordOwners = linkedMapOf<String, String>()
        val caches = array(root["caches"], "caches")
        require(caches.size() == roles.size) { "Source archive requires exactly four cache roles" }
        caches.forEach { cache ->
            fields(cache, setOf("role", "name", "exists", "configuration", "recordCount", "records"))
            val role = text(cache["role"], "cache role")
            val name = text(cache["name"], "cache name")
            require(role in roles && foundRoles.add(role) && names.add(name)) { "Unknown or duplicate cache role or name" }
            require(cache["exists"].isBoolean) { "Cache existence must be boolean" }
            val records = array(cache["records"], "cache records")
            require(cache["recordCount"].isInt && cache["recordCount"].intValue() == records.size()) {
                "Declared source record count does not match"
            }
            val configuration = cache["configuration"]
            typed(configuration)
            if (cache["exists"].booleanValue()) {
                require(configuration[0].textValue() == "object" &&
                    configuration[1].textValue() == "org.apache.ignite.configuration.CacheConfiguration") {
                    "Existing cache requires its declared raw CacheConfiguration"
                }
                val nameField = configuration[2].firstOrNull { it[0].textValue() == "name" }?.get(2)
                require(nameField != null && nameField[0].textValue() == "string" && nameField[1].textValue() == name) {
                    "Declared cache configuration name does not match its catalog entry"
                }
            } else {
                require(configuration[0].textValue() == "null" && records.isEmpty) { "Missing caches cannot contain configuration or records" }
            }
            val keys = hashSetOf<String>()
            records.forEach { record ->
                fields(record, setOf("id", "clientId", "key", "value"))
                val id = text(record["id"], "record id")
                val clientId = text(record["clientId"], "record client")
                require(recordOwners.putIfAbsent(id, clientId) == null) { "Duplicate source record id" }
                typed(record["key"])
                typed(record["value"])
                require(record["key"][0].textValue() != "null" && record["value"][0].textValue() != "null") {
                    "Source records require non-null keys and values"
                }
                require(keys.add(canonicalDigest(record["key"]))) { "Duplicate encoded source cache key" }
            }
        }

        val clients = hashSetOf<String>()
        val usedRecords = hashSetOf<String>()
        array(root["clients"], "clients").forEach { client ->
            fields(client, setOf("clientId", "action", "reason", "records", "evidence"))
            val id = text(client["clientId"], "client disposition")
            require(clients.add(id)) { "Duplicate client disposition" }
            require(text(client["action"], "client action") in setOf("IMPORT", "EXCLUDE")) { "Unknown proposed client disposition" }
            text(client["reason"], "client disposition reason")
            val records = references(client["records"], "source records")
            require(records.isNotEmpty() && records.all { recordOwners[it] == id && usedRecords.add(it) }) {
                "Client disposition must reference its declared records exactly once"
            }
            evidenceReferences(client["evidence"])
        }
        require(usedRecords == recordOwners.keys && clients == recordOwners.values.toSet()) { "Source record dispositions are incomplete" }
        require(usedEvidence == evidence.keys) { "Source archive contains unreferenced evidence" }
    }

    private fun fields(node: JsonNode, expected: Set<String>) {
        require(node.isObject && node.fieldNames().asSequence().toSet() == expected) { "Invalid source archive object fields" }
    }

    private fun text(node: JsonNode, label: String): String {
        require(node.isTextual && node.textValue().isNotBlank()) { "$label must be a nonblank string" }
        return node.textValue()
    }

    private fun array(node: JsonNode, label: String): JsonNode {
        require(node.isArray) { "$label must be an array" }
        return node
    }

    private fun references(node: JsonNode, label: String): List<String> = array(node, label).map { text(it, label) }.also {
        require(it.toSet().size == it.size) { "Duplicate $label reference" }
    }

    private fun binary(node: JsonNode): ByteArray {
        require(node.isTextual) { "Archive binary data must be Base64 text" }
        val encoded = node.textValue()
        val bytes = try { Base64.getDecoder().decode(encoded) } catch (failure: IllegalArgumentException) {
            throw IllegalArgumentException("Invalid archive Base64", failure)
        }
        require(Base64.getEncoder().encodeToString(bytes) == encoded) { "Archive Base64 must use canonical encoding" }
        return bytes
    }

    private fun typed(node: JsonNode) {
        require(node.isArray && node.size() > 0 && node[0].isTextual) { "Invalid typed archive node" }
        val tag = node[0].textValue()
        fun arity(size: Int) { require(node.size() == size) { "Invalid $tag node arity" } }
        when (tag) {
            "null" -> arity(1)
            "bool" -> { arity(2); require(node[1].isBoolean) { "Invalid archive bool" } }
            "i8", "i16", "i32" -> {
                arity(2)
                require(node[1].isInt && when (tag) {
                    "i8" -> node[1].intValue() in Byte.MIN_VALUE..Byte.MAX_VALUE
                    "i16" -> node[1].intValue() in Short.MIN_VALUE..Short.MAX_VALUE
                    else -> true
                }) { "Invalid archive $tag" }
            }
            "i64" -> {
                arity(2)
                val value = text(node[1], "archive i64")
                require(decimalLong.matches(value) && value.toLongOrNull() != null) { "Invalid canonical archive Long" }
            }
            "string" -> { arity(2); require(node[1].isTextual) { "Invalid archive string" } }
            "bytes" -> { arity(2); binary(node[1]) }
            "char", "f32", "f64" -> {
                arity(2)
                val width = when (tag) { "char" -> 4; "f32" -> 8; else -> 16 }
                require(node[1].isTextual && node[1].textValue().matches(Regex("[0-9a-f]{$width}"))) {
                    "Invalid archive $tag bit representation"
                }
            }
            "list" -> { arity(2); array(node[1], "typed list").forEach(::typed) }
            "array" -> {
                arity(3)
                val component = text(node[1], "array component type")
                array(node[2], "typed array").forEach { typed(it); primitive(component, it) }
            }
            "map" -> {
                arity(2)
                val keys = hashSetOf<String>()
                array(node[1], "typed map").forEach { pair ->
                    require(pair.isArray && pair.size() == 2) { "Invalid typed map entry" }
                    typed(pair[0]); typed(pair[1])
                    require(keys.add(canonicalDigest(pair[0]))) { "Duplicate encoded typed map key" }
                }
            }
            "object" -> {
                arity(3)
                text(node[1], "declared object type")
                val names = hashSetOf<String>()
                array(node[2], "declared object fields").forEach { field ->
                    require(field.isArray && field.size() == 3) { "Invalid declared object field" }
                    require(names.add(text(field[0], "declared field name"))) { "Duplicate declared object field" }
                    val declaration = text(field[1], "declared field type")
                    typed(field[2])
                    primitive(declaration, field[2])
                }
            }
            "enum" -> { arity(3); text(node[1], "declared enum type"); text(node[2], "declared enum constant") }
            else -> throw IllegalArgumentException("Unknown archive type tag: $tag")
        }
    }

    private fun primitive(declaration: String, node: JsonNode) {
        primitiveTags[declaration]?.let { expected ->
            require(node[0].textValue() == expected) { "Declared primitive $declaration does not match its typed value" }
        }
    }

    private fun wellFormedUnicode(value: String): Boolean {
        var index = 0
        while (index < value.length) {
            val character = value[index++]
            if (Character.isHighSurrogate(character)) {
                if (index >= value.length || !Character.isLowSurrogate(value[index++])) return false
            } else if (Character.isLowSurrogate(character)) return false
        }
        return true
    }

    private fun canonicalDigest(node: JsonNode): String {
        val digest = MessageDigest.getInstance("SHA-256")
        mapper.factory.createGenerator(DigestOutputStream(OutputStream.nullOutputStream(), digest)).use { output ->
            canonical(node, output)
        }
        return HexFormat.of().formatHex(digest.digest())
    }

    private fun canonical(node: JsonNode, output: JsonGenerator) {
        when {
            node.isObject -> {
                output.writeStartObject()
                node.fieldNames().asSequence().sorted().forEach { name -> output.writeFieldName(name); canonical(node[name], output) }
                output.writeEndObject()
            }
            node.isArray -> { output.writeStartArray(); node.forEach { canonical(it, output) }; output.writeEndArray() }
            node.isTextual -> output.writeString(node.textValue())
            node.isIntegralNumber -> output.writeNumber(node.bigIntegerValue())
            node.isBoolean -> output.writeBoolean(node.booleanValue())
            node.isNull -> output.writeNull()
            else -> throw IllegalArgumentException("Unsupported archive JSON scalar")
        }
    }

    private fun digest(bytes: ByteArray): String = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
}
