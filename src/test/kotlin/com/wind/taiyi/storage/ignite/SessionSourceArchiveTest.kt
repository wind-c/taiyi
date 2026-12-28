package com.wind.taiyi.storage.ignite

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.Base64
import java.util.HexFormat

class SessionSourceArchiveTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun `source archive round trip retains raw types field order and bytes without authorizing import`() {
        val document = fixture()
        val content = document.encodePrettily().toByteArray(Charsets.UTF_8)
        val archive = directory.resolve("source.json")

        val digest = SessionSourceArchive.write(archive, content)
        val restored = SessionSourceArchive.read(archive, digest)
        val report = SessionSourceArchive.inspect(archive, digest)

        assertArrayEquals(content, Files.readAllBytes(archive))
        assertEquals(sha(content), digest)
        assertEquals(document, restored)
        assertEquals("structural-integrity-only", report.getString("scope"))
        assertEquals(digest, report.getString("archiveSha256"))
        assertEquals(JsonObject().put("caches", 4L).put("records", 1L).put("clients", 1L).put("evidence", 1L),
            report.getJsonObject("counts"))
        val fields = restored.getJsonArray("caches").getJsonObject(0).getJsonArray("records")
            .getJsonObject(0).getJsonArray("value").getJsonArray(2)
        assertEquals(listOf("id", "values"), fields.map { (it as JsonArray).getString(0) })
        val values = fields.getJsonArray(1).getJsonArray(2).getJsonArray(1)
        assertEquals(JsonArray().add("i32").add(1), values.getJsonArray(0))
        assertEquals(JsonArray().add("i64").add("1"), values.getJsonArray(1))
        assertEquals(JsonArray().add("bytes").add("AAH/"), values.getJsonArray(3))
    }

    @Test
    fun `proposed import binding preserves source provenance without normalizing`() {
        val archive = directory.resolve("binding.json")
        val digest = SessionSourceArchive.write(archive, fixture().encode().toByteArray(Charsets.UTF_8))

        val binding = SessionSourceArchive.proposedImportBinding(archive, digest, "device")

        assertEquals(digest, binding.archiveSha256)
        assertEquals("synthetic-v1", binding.schemaId)
        assertEquals("cut-1", binding.cutId)
        assertEquals(listOf("raw-client-1"), binding.sourceRecordIds)
        assertEquals(emptyList<String>(), binding.evidenceIds)
    }

    @Test
    fun `proposed import binding rejects missing or excluded clients`() {
        val missingArchive = directory.resolve("missing-client.json")
        val digest = SessionSourceArchive.write(missingArchive, fixture().encode().toByteArray(Charsets.UTF_8))
        assertThrows(IllegalStateException::class.java) {
            SessionSourceArchive.proposedImportBinding(missingArchive, digest, "unknown")
        }

        val excluded = fixture().also { it.getJsonArray("clients").getJsonObject(0).put("action", "EXCLUDE") }
        val excludedArchive = directory.resolve("excluded-client.json")
        val excludedDigest = SessionSourceArchive.write(excludedArchive, excluded.encode().toByteArray(Charsets.UTF_8))
        assertThrows(IllegalArgumentException::class.java) {
            SessionSourceArchive.proposedImportBinding(excludedArchive, excludedDigest, "device")
        }
    }

    @Test
    fun `empty catalog has an independent canonical digest and exact report fields`() {
        val document = fixture()
        document.getJsonArray("caches").forEach { entry ->
            (entry as JsonObject).put("exists", false).put("configuration", node("null"))
                .put("recordCount", 0).put("records", JsonArray())
        }
        document.put("clients", JsonArray())
        val content = document.encode().toByteArray(Charsets.UTF_8)
        val archive = directory.resolve("empty.json")
        val digest = SessionSourceArchive.write(archive, content)

        val report = SessionSourceArchive.inspect(archive, digest)

        assertEquals(setOf("scope", "archiveSha256", "recordsSha256", "counts"), report.fieldNames())
        // Independently calculated from sorted JSON object properties and unchanged array order.
        assertEquals("5cf2ecc0111b10ad73f40fe2991a971a7a989b8c2e14937a26f1646cb3b6abf7",
            report.getString("recordsSha256"))
        assertEquals(JsonObject().put("caches", 4L).put("records", 0L).put("clients", 0L).put("evidence", 1L),
            report.getJsonObject("counts"))
        assertEquals(document, SessionSourceArchive.read(archive, digest))
    }

    @Test
    fun `every raw leaf and container preserves its declared representation and order`() {
        val values = JsonArray()
            .add(node("null")).add(node("bool", true)).add(node("bool", false))
            .add(node("i8", -128)).add(node("i8", 127))
            .add(node("i16", -32768)).add(node("i16", 32767))
            .add(node("i32", Int.MIN_VALUE)).add(node("i32", Int.MAX_VALUE))
            .add(node("i64", Long.MIN_VALUE.toString())).add(node("i64", "0"))
            .add(node("i64", Long.MAX_VALUE.toString()))
            .add(node("string", "")).add(node("string", "设备\u0000\n😀e\u0301"))
            .add(node("bytes", "")).add(node("bytes", "AAH/"))
            .add(node("char", "0000")).add(node("char", "d800")).add(node("char", "ffff"))
            .add(node("f32", "80000000")).add(node("f32", "7fc00001"))
            .add(node("f64", "8000000000000000")).add(node("f64", "7ff8000000000001"))
            .add(node("array", "int", JsonArray().add(node("i32", 2)).add(node("i32", 1))))
            .add(node("array", "unknown.Component", JsonArray().add(node("null")).add(node("string", "x"))))
            .add(node("list", JsonArray().add(node("string", "z")).add(node("string", "a"))))
            .add(node("map", JsonArray()
                .add(JsonArray().add(node("i32", 1)).add(node("string", "first")))
                .add(JsonArray().add(node("i64", "1")).add(node("string", "second")))))
            .add(node("enum", "unknown.EnumMustNotBeLoaded", "UNRECOGNIZED"))
            .add(objectValue("unknown.ClassMustNotBeLoaded", JsonArray()
                .add(field("z", "unknown.Type", node("null")))
                .add(field("a", "java.lang.String", node("string", "保留")))))
        val document = fixture()
        record(document).put("value", node("list", values))
        document.getJsonObject("source").put("schemaId", "unknown-schema")
        val archive = directory.resolve("types.json")
        val digest = SessionSourceArchive.write(archive, document.encode().toByteArray(Charsets.UTF_8))

        assertEquals(document, SessionSourceArchive.read(archive, digest))
        assertEquals(node("list", values), record(SessionSourceArchive.read(archive, digest)).getJsonArray("value"))
    }

    @Test
    fun `changing equal numeric values from Int to Long changes the records digest`() {
        val integer = fixture().also { record(it).put("value", node("i32", 1)) }
        val long = fixture().also { record(it).put("value", node("i64", "1")) }
        val reports = listOf(integer, long).mapIndexed { index, document ->
            val archive = directory.resolve("number-$index.json")
            val digest = SessionSourceArchive.write(archive, document.encode().toByteArray(Charsets.UTF_8))
            assertEquals(record(document).getJsonArray("value"),
                record(SessionSourceArchive.read(archive, digest)).getJsonArray("value"))
            SessionSourceArchive.inspect(archive, digest)
        }

        assertNotEquals(reports[0].getString("recordsSha256"), reports[1].getString("recordsSha256"))
    }

    @Test
    fun `formatting and source metadata do not change the canonical records digest`() {
        val first = fixture()
        val second = fixture().also {
            it.getJsonObject("source").put("schemaId", "another-opaque-schema").put("cutId", "another-cut")
            client(it).put("reason", "another proposal")
        }
        val reports = listOf(first.encode(), second.encodePrettily()).mapIndexed { index, json ->
            val archive = directory.resolve("format-$index.json")
            val digest = SessionSourceArchive.write(archive, json.toByteArray(Charsets.UTF_8))
            SessionSourceArchive.inspect(archive, digest)
        }

        assertNotEquals(reports[0].getString("archiveSha256"), reports[1].getString("archiveSha256"))
        assertEquals(reports[0].getString("recordsSha256"), reports[1].getString("recordsSha256"))
    }

    @Test
    fun `separate clients may share evidence and propose exclusion without implying admission`() {
        val document = fixture()
        addRecord(document, "raw-client-2", "other-device", node("string", "other-device"))
        client(document).put("evidence", JsonArray().add("cut-evidence"))
        document.getJsonArray("clients").add(JsonObject().put("clientId", "other-device")
            .put("action", "EXCLUDE").put("reason", "not proposed for import")
            .put("records", JsonArray().add("raw-client-2")).put("evidence", JsonArray().add("cut-evidence")))
        val archive = directory.resolve("shared-evidence.json")
        val digest = SessionSourceArchive.write(archive, document.encode().toByteArray(Charsets.UTF_8))

        assertEquals(document, SessionSourceArchive.read(archive, digest))
        assertEquals(2L, SessionSourceArchive.inspect(archive, digest).getJsonObject("counts").getLong("clients"))
        assertEquals("structural-integrity-only", SessionSourceArchive.inspect(archive, digest).getString("scope"))
    }

    @Test
    fun `archive hash rejects altered bytes before structural inspection`() {
        val archive = directory.resolve("altered.json")
        val original = fixture().encode().toByteArray(Charsets.UTF_8)
        val digest = SessionSourceArchive.write(archive, original)
        Files.write(archive, fixture().encodePrettily().toByteArray(Charsets.UTF_8))

        assertTrue(assertThrows(IllegalArgumentException::class.java) {
            SessionSourceArchive.read(archive, digest)
        }.message.orEmpty().contains("SHA-256"))
        assertThrows(IllegalArgumentException::class.java) { SessionSourceArchive.inspect(archive, digest) }
    }

    @ParameterizedTest(name = "rejects inconsistent envelope: {0}")
    @ValueSource(strings = ["format", "format-type", "root-fields", "source-fields", "writer-identity",
        "blank-source", "missing-evidence", "duplicate-evidence-reference", "missing-cut-evidence",
        "duplicate-evidence", "orphan-evidence", "evidence-hash", "evidence-kind", "cache-role",
        "cache-count", "cache-name", "cache-exists", "missing-cache-data", "configuration-type",
        "configuration-name", "record-count", "duplicate-record", "duplicate-key", "null-record",
        "record-fields", "missing-disposition", "duplicate-client", "disposition-reference",
        "cross-client", "disposition-action", "disposition-reason"])
    fun `inconsistent envelope is rejected without publishing output`(scenario: String) {
        val document = fixture()
        when (scenario) {
            "format" -> document.put("format", 2)
            "format-type" -> document.put("format", 1.0)
            "root-fields" -> document.put("unexpected", true)
            "source-fields" -> document.getJsonObject("source").remove("cutId")
            "writer-identity" -> document.getJsonObject("source").put("writerCommit", "AB".repeat(20))
            "blank-source" -> document.getJsonObject("source").put("schemaId", " ")
            "missing-evidence" -> document.getJsonObject("source").put("evidence", JsonArray().add("missing"))
            "duplicate-evidence-reference" -> document.getJsonObject("source")
                .put("evidence", JsonArray().add("cut-evidence").add("cut-evidence"))
            "missing-cut-evidence" -> document.getJsonArray("evidence").getJsonObject(0).put("kind", "WRITER")
            "duplicate-evidence" -> document.getJsonArray("evidence").add(document.getJsonArray("evidence").getJsonObject(0).copy())
            "orphan-evidence" -> document.getJsonArray("evidence").add(document.getJsonArray("evidence").getJsonObject(0)
                .copy().put("id", "orphan").put("kind", "PROTOCOL"))
            "evidence-hash" -> document.getJsonArray("evidence").getJsonObject(0).put("sha256", "00".repeat(32))
            "evidence-kind" -> document.getJsonArray("evidence").getJsonObject(0).put("kind", "UNKNOWN")
            "cache-role" -> cache(document, 1).put("role", "CLIENTS")
            "cache-count" -> document.getJsonArray("caches").remove(3)
            "cache-name" -> cache(document, 1).put("name", cache(document).getString("name"))
            "cache-exists" -> cache(document).put("exists", "true")
            "missing-cache-data" -> cache(document).put("exists", false)
            "configuration-type" -> cache(document).put("configuration", objectValue("unknown.Configuration", JsonArray()))
            "configuration-name" -> cache(document).getJsonArray("configuration").getJsonArray(2)
                .getJsonArray(0).set(2, node("string", "another-cache"))
            "record-count" -> cache(document).put("recordCount", 0)
            "duplicate-record" -> addRecord(document, "raw-client-1", "device", node("string", "another-key"))
            "duplicate-key" -> addRecord(document, "raw-client-2", "device", node("string", "device"))
            "null-record" -> record(document).put("value", node("null"))
            "record-fields" -> record(document).put("unexpected", "field")
            "missing-disposition" -> document.put("clients", JsonArray())
            "duplicate-client" -> document.getJsonArray("clients").add(client(document).copy())
            "disposition-reference" -> client(document).put("records", JsonArray().add("raw-client-1").add("raw-client-1"))
            "cross-client" -> client(document).put("clientId", "another-device")
            "disposition-action" -> client(document).put("action", "COMPLETE")
            "disposition-reason" -> client(document).put("reason", " ")
            else -> error("Unknown test scenario: $scenario")
        }

        assertRejected(document.encode().toByteArray(Charsets.UTF_8))
    }

    @ParameterizedTest(name = "rejects typed value: {0}")
    @ValueSource(strings = ["unknown-tag", "empty-node", "null-arity", "bool-type", "i8-range", "i16-range",
        "i32-range", "i32-fraction", "i64-number", "i64-leading-plus", "i64-leading-zero", "i64-negative-zero",
        "i64-overflow", "bytes-unpadded", "bytes-noncanonical-bits", "bytes-whitespace", "bytes-invalid",
        "char-bits", "f32-bits", "f64-bits", "list-shape", "array-component", "map-entry",
        "map-duplicate-key", "object-duplicate-field", "object-field-shape", "enum-constant"])
    fun `invalid raw type declarations are rejected`(scenario: String) {
        val invalid = when (scenario) {
            "unknown-tag" -> node("bigint", "1")
            "empty-node" -> JsonArray()
            "null-arity" -> node("null", "extra")
            "bool-type" -> node("bool", "true")
            "i8-range" -> node("i8", 128)
            "i16-range" -> node("i16", -32769)
            "i32-range" -> node("i32", 2147483648L)
            "i32-fraction" -> node("i32", 1.0)
            "i64-number" -> node("i64", 1)
            "i64-leading-plus" -> node("i64", "+1")
            "i64-leading-zero" -> node("i64", "01")
            "i64-negative-zero" -> node("i64", "-0")
            "i64-overflow" -> node("i64", "9223372036854775808")
            "bytes-unpadded" -> node("bytes", "AQ")
            "bytes-noncanonical-bits" -> node("bytes", "AR==")
            "bytes-whitespace" -> node("bytes", "AQ==\n")
            "bytes-invalid" -> node("bytes", "***=")
            "char-bits" -> node("char", "D800")
            "f32-bits" -> node("f32", "0000000")
            "f64-bits" -> node("f64", "7FF0000000000000")
            "list-shape" -> node("list", JsonObject())
            "array-component" -> node("array", " ", JsonArray())
            "map-entry" -> node("map", JsonArray().add(JsonArray().add(node("string", "one"))))
            "map-duplicate-key" -> node("map", JsonArray()
                .add(JsonArray().add(node("i32", 1)).add(node("string", "one")))
                .add(JsonArray().add(node("i32", 1)).add(node("string", "another"))))
            "object-duplicate-field" -> objectValue("opaque.Type", JsonArray()
                .add(field("same", "int", node("i32", 1))).add(field("same", "long", node("i64", "1"))))
            "object-field-shape" -> objectValue("opaque.Type", JsonArray().add(JsonArray().add("field").add("int")))
            "enum-constant" -> node("enum", "opaque.Enum", " ")
            else -> error("Unknown test scenario: $scenario")
        }
        val document = fixture().also { record(it).put("value", invalid) }

        assertRejected(document.encode().toByteArray(Charsets.UTF_8))
    }

    @ParameterizedTest(name = "primitive declaration {0} requires its tag in fields and arrays")
    @ValueSource(strings = ["byte", "short", "int", "long", "boolean", "bool", "char", "float", "double"])
    fun `primitive fields and array components reject mismatched tags and null`(declaration: String) {
        listOf(node("string", "wrong-tag"), node("null")).forEachIndexed { index, wrong ->
            val fieldDocument = fixture().also { record(it).put("value", objectValue("opaque.Type",
                JsonArray().add(field("primitive", declaration, wrong)))) }
            assertRejected(fieldDocument.encode().toByteArray(Charsets.UTF_8), "field-$index")
            val arrayDocument = fixture().also { record(it).put("value", node("array", declaration, JsonArray().add(wrong))) }
            assertRejected(arrayDocument.encode().toByteArray(Charsets.UTF_8), "array-$index")
        }
    }

    @ParameterizedTest(name = "strict JSON rejects {0}")
    @ValueSource(strings = ["duplicate-field", "trailing-object", "trailing-scalar", "utf16", "invalid-utf8",
        "unpaired-high-surrogate", "unpaired-low-surrogate"])
    fun `strict parser rejects ambiguous JSON and malformed encodings`(scenario: String) {
        val json = fixture().encode()
        val content = when (scenario) {
            "duplicate-field" -> json.replaceFirst("\"format\":1", "\"format\":1,\"format\":1").toByteArray(Charsets.UTF_8)
            "trailing-object" -> "$json {}".toByteArray(Charsets.UTF_8)
            "trailing-scalar" -> "$json true".toByteArray(Charsets.UTF_8)
            "utf16" -> json.toByteArray(Charsets.UTF_16)
            "invalid-utf8" -> json.toByteArray(Charsets.UTF_8) + byteArrayOf(0xc3.toByte(), 0x28)
            "unpaired-high-surrogate" -> json.replace("synthetic-v1", "\\ud800").toByteArray(Charsets.UTF_8)
            "unpaired-low-surrogate" -> json.replace("synthetic-v1", "\\udc00").toByteArray(Charsets.UTF_8)
            else -> error("Unknown test scenario: $scenario")
        }

        assertRejected(content)
    }

    @Test
    fun `CLI writes a new structural report and accepts reordered options`() {
        val archive = directory.resolve("cli.json")
        val digest = SessionSourceArchive.write(archive, fixture().encode().toByteArray(Charsets.UTF_8))
        val report = directory.resolve("report.json")

        val result = SessionSourceArchive.run(arrayOf("inspect-archive", "--report", report.toString(),
            "--sha256", digest, "--archive", archive.toString()))

        assertEquals(SessionSourceArchive.inspect(archive, digest), result)
        assertEquals(result, JsonObject(Files.readString(report)))
        assertEquals(setOf("cli.json", "report.json"), directoryEntries())
    }

    @ParameterizedTest(name = "CLI failure preserves inputs and publishes no report: {0}")
    @ValueSource(strings = ["command", "missing-option", "duplicate-option", "unknown-option", "empty-option", "wrong-hash"])
    fun `CLI rejects invalid arguments without leaving temporary output`(scenario: String) {
        val content = fixture().encode().toByteArray(Charsets.UTF_8)
        val archive = directory.resolve("cli.json")
        val digest = SessionSourceArchive.write(archive, content)
        val report = directory.resolve("report.json")
        val arguments = arrayOf("inspect-archive", "--archive", archive.toString(), "--sha256", digest, "--report", report.toString())
        when (scenario) {
            "command" -> arguments[0] = "import-archive"
            "missing-option" -> Unit
            "duplicate-option" -> arguments[5] = "--archive"
            "unknown-option" -> arguments[5] = "--output"
            "empty-option" -> arguments[6] = " "
            "wrong-hash" -> arguments[4] = "00".repeat(32)
            else -> error("Unknown test scenario: $scenario")
        }

        assertThrows(IllegalArgumentException::class.java) {
            SessionSourceArchive.run(if (scenario == "missing-option") arguments.copyOfRange(0, 5) else arguments)
        }
        assertArrayEquals(content, Files.readAllBytes(archive))
        assertEquals(setOf("cli.json"), directoryEntries())
    }

    @Test
    fun `existing archives reports and missing parents are protected`() {
        val archive = directory.resolve("existing.json")
        val content = fixture().encode().toByteArray(Charsets.UTF_8)
        val digest = SessionSourceArchive.write(archive, content)
        val report = directory.resolve("existing-report.json")
        val marker = "existing report must survive".toByteArray(Charsets.UTF_8)
        Files.write(report, marker)

        assertThrows(IllegalArgumentException::class.java) { SessionSourceArchive.write(archive, byteArrayOf()) }
        assertThrows(IllegalArgumentException::class.java) {
            SessionSourceArchive.run(arrayOf("inspect-archive", "--archive", archive.toString(), "--sha256", digest,
                "--report", report.toString()))
        }
        assertThrows(IllegalArgumentException::class.java) {
            SessionSourceArchive.write(directory.resolve("missing-parent/archive.json"), content)
        }
        assertArrayEquals(content, Files.readAllBytes(archive))
        assertArrayEquals(marker, Files.readAllBytes(report))
        assertEquals(setOf("existing.json", "existing-report.json"), directoryEntries())
    }

    @Test
    fun `expected hash requires canonical lowercase full length hex`() {
        val archive = directory.resolve("hash.json")
        val digest = SessionSourceArchive.write(archive, fixture().encode().toByteArray(Charsets.UTF_8))
        listOf(digest.uppercase(), digest.dropLast(1), "g".repeat(64), " $digest").forEach { invalid ->
            assertThrows(IllegalArgumentException::class.java) { SessionSourceArchive.read(archive, invalid) }
            assertThrows(IllegalArgumentException::class.java) { SessionSourceArchive.inspect(archive, invalid) }
        }
    }

    @Test
    fun `byte budget accepts exactly 32 MiB and rejects the next byte before parsing`() {
        val maxBytes = 32 * 1024 * 1024
        val document = fixture().also { it.getJsonObject("source").put("schemaId", "") }
        val overhead = document.encode().toByteArray(Charsets.UTF_8).size
        document.getJsonObject("source").put("schemaId", "x".repeat(maxBytes - overhead))
        val content = document.encode().toByteArray(Charsets.UTF_8)
        assertEquals(maxBytes, content.size)
        val archive = directory.resolve("max-bytes.json")
        val digest = SessionSourceArchive.write(archive, content)
        assertEquals(digest, sha(Files.readAllBytes(archive)))
        assertEquals(maxBytes, SessionSourceArchive.read(archive, digest).encode().toByteArray(Charsets.UTF_8).size)

        assertRejected(content + ' '.code.toByte(), "too-many-bytes", "33554432 bytes")
    }

    @Test
    fun `token budget accepts exactly 250000 tokens and rejects the next token`() {
        val document = fixture().also { record(it).put("value", node("list", JsonArray())) }
        val baseTokens = tokenCount(document)
        val remaining = 250_000 - baseTokens
        val children = JsonArray()
        repeat(remaining / 3 - if (remaining % 3 == 0) 0 else 1) { children.add(node("null")) }
        when (remaining % 3) {
            1 -> children.add(node("list", JsonArray())) // four tokens, one above the three-token null
            2 -> children.add(node("enum", "opaque.Budget", "VALUE")) // five tokens, two above null
        }
        record(document).put("value", node("list", children))
        assertEquals(250_000, tokenCount(document))
        val archive = directory.resolve("max-tokens.json")
        val content = document.encode().toByteArray(Charsets.UTF_8)
        val digest = SessionSourceArchive.write(archive, content)
        assertEquals(digest, sha(Files.readAllBytes(archive)))

        val nullIndex = children.list.indexOfFirst { it == node("null") }
        assertTrue(nullIndex >= 0)
        children.set(nullIndex, node("list", JsonArray()))
        assertTrue(tokenCount(document) > 250_000)
        assertRejected(document.encode().toByteArray(Charsets.UTF_8), "too-many-tokens", "250000 token")
    }

    @Test
    fun `depth budget accepts depth 32 and rejects a valid typed value beyond the budget`() {
        fun nestedValue(levels: Int): JsonArray {
            var value = node("string", "leaf")
            repeat(levels) { value = node("list", JsonArray().add(value)) }
            return value
        }
        val document = fixture().also { record(it).put("value", nestedValue(13)) }
        val archive = directory.resolve("max-depth.json")
        val digest = SessionSourceArchive.write(archive, document.encode().toByteArray(Charsets.UTF_8))
        assertEquals(document, SessionSourceArchive.read(archive, digest))

        record(document).put("value", nestedValue(14))
        assertRejected(document.encode().toByteArray(Charsets.UTF_8), "too-deep", "depth")
    }

    private fun assertRejected(content: ByteArray, name: String = "invalid", errorFragment: String? = null) {
        val before = directoryEntries()
        val output = directory.resolve("$name-output.json")
        val writeFailure = assertThrows(IllegalArgumentException::class.java) { SessionSourceArchive.write(output, content) }
        assertFalse(Files.exists(output))
        assertEquals(before, directoryEntries(), "Failed writes must remove temporary files")
        val raw = directory.resolve("$name-input.json")
        Files.write(raw, content)
        val readFailure = assertThrows(IllegalArgumentException::class.java) { SessionSourceArchive.read(raw, sha(content)) }
        val inspectFailure = assertThrows(IllegalArgumentException::class.java) { SessionSourceArchive.inspect(raw, sha(content)) }
        if (errorFragment != null) {
            listOf(writeFailure, readFailure, inspectFailure).forEach { failure ->
                val causes = generateSequence<Throwable>(failure) { it.cause }.joinToString(" ") { it.message.orEmpty() }
                assertTrue(causes.contains(errorFragment, ignoreCase = true), causes)
            }
        }
        assertEquals(before + "$name-input.json", directoryEntries())
    }

    private fun directoryEntries(): Set<String> = Files.list(directory).use { entries ->
        entries.map { it.fileName.toString() }.toList().toSet()
    }

    private fun tokenCount(value: Any?): Int = when (value) {
        is JsonObject -> 2 + value.fieldNames().sumOf { 1 + tokenCount(value.getValue(it)) }
        is JsonArray -> 2 + value.sumOf { tokenCount(it) }
        else -> 1
    }

    private fun cache(document: JsonObject, index: Int = 0): JsonObject = document.getJsonArray("caches").getJsonObject(index)
    private fun record(document: JsonObject): JsonObject = cache(document).getJsonArray("records").getJsonObject(0)
    private fun client(document: JsonObject): JsonObject = document.getJsonArray("clients").getJsonObject(0)
    private fun addRecord(document: JsonObject, id: String, owner: String, key: JsonArray) {
        val cache = cache(document)
        cache.getJsonArray("records").add(record(document).copy().put("id", id).put("clientId", owner).put("key", key))
        cache.put("recordCount", cache.getJsonArray("records").size())
    }
    private fun node(vararg values: Any?): JsonArray = JsonArray(values.toList())

    private fun fixture(): JsonObject {
        // Synthetic provenance remains untrusted even though its bytes and references are coherent.
        val evidence = "synthetic cut descriptor; not deployment evidence".toByteArray(Charsets.UTF_8)
        val values = JsonArray().add(JsonArray().add("i32").add(1)).add(JsonArray().add("i64").add("1"))
            .add(JsonArray().add("null")).add(JsonArray().add("bytes").add("AAH/"))
            .add(JsonArray().add("list").add(JsonArray().add(JsonArray().add("string").add("second"))
                .add(JsonArray().add("string").add("first"))))
            .add(JsonArray().add("map").add(JsonArray()
                .add(JsonArray().add(JsonArray().add("i32").add(1)).add(JsonArray().add("string").add("int")))
                .add(JsonArray().add(JsonArray().add("i64").add("1")).add(JsonArray().add("string").add("long")))))
        val value = objectValue("example.CapturedRecord", JsonArray()
            .add(field("id", "java.lang.String", JsonArray().add("string").add("device")))
            .add(field("values", "java.util.List", JsonArray().add("list").add(values))))
        val caches = JsonArray()
        listOf("CLIENTS", "SESSIONS", "SUBSCRIPTIONS", "INFLIGHT_MESSAGES").forEachIndexed { index, role ->
            val name = "actual-cache-$index"
            val records = JsonArray()
            if (index == 0) records.add(JsonObject().put("id", "raw-client-1").put("clientId", "device")
                .put("key", JsonArray().add("string").add("device")).put("value", value))
            caches.add(JsonObject().put("role", role).put("name", name).put("exists", index == 0)
                .put("configuration", if (index == 0) objectValue("org.apache.ignite.configuration.CacheConfiguration",
                    JsonArray().add(field("name", "java.lang.String", JsonArray().add("string").add(name))))
                    else JsonArray().add("null"))
                .put("recordCount", records.size()).put("records", records))
        }
        return JsonObject().put("format", 1).put("source", JsonObject().put("writerCommit", "ab".repeat(20))
            .put("writerArtifactSha256", "cd".repeat(32)).put("schemaId", "synthetic-v1").put("cutId", "cut-1")
            .put("evidence", JsonArray().add("cut-evidence")))
            .put("evidence", JsonArray().add(JsonObject().put("id", "cut-evidence").put("kind", "IMMUTABLE_CUT")
                .put("sha256", sha(evidence)).put("bytes", Base64.getEncoder().encodeToString(evidence))))
            .put("caches", caches).put("clients", JsonArray().add(JsonObject().put("clientId", "device")
                .put("action", "IMPORT").put("reason", "proposed only; independent admission is required")
                .put("records", JsonArray().add("raw-client-1")).put("evidence", JsonArray())))
    }

    private fun objectValue(type: String, fields: JsonArray) = JsonArray().add("object").add(type).add(fields)
    private fun field(name: String, type: String, value: JsonArray) = JsonArray().add(name).add(type).add(value)
    private fun sha(bytes: ByteArray) = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
}
