package com.wind.taiyi.storage.ignite

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat

class SessionSourceArchiveNormalizerTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun `normalization emits blocked plan without constructing normalized sessions`() {
        val archive = directory.resolve("source.json")
        val bytes = fixture().encode().toByteArray(Charsets.UTF_8)
        val digest = SessionSourceArchive.write(archive, bytes)

        val plan = SessionSourceArchiveNormalizer.normalize(archive, digest)

        assertEquals(SessionSourceArchiveNormalizer.SCOPE, plan.scope)
        assertEquals(digest, plan.archiveSha256)
        assertEquals("synthetic-v1", plan.schemaId)
        assertEquals(listOf("NO_TRUSTED_LEGACY_DECODER:synthetic-v1", "SOURCE_PROVENANCE_NOT_ADMITTED"),
            plan.blockedReasons)
        assertTrue(plan.normalizedClientIds.isEmpty())
        assertEquals(listOf("alpha", "zeta"), plan.clients.map { it.clientId })
        assertEquals(listOf("raw-alpha", "raw-alpha-2"), plan.clients.first().sourceRecordIds)
        assertEquals(listOf("alpha-evidence", "cut-evidence"), plan.clients.first().evidenceIds)
        assertEquals(listOf("raw-zeta"), plan.clients.last().sourceRecordIds)
        assertEquals(listOf("zeta-evidence"), plan.clients.last().evidenceIds)
        assertTrue(plan.planSha256.matches(Regex("[0-9a-f]{64}")))
        assertEquals(setOf("source.json"), directoryEntries())
    }

    @Test
    fun `identical archive bytes produce a stable plan digest`() {
        val archive = directory.resolve("stable.json")
        val bytes = fixture().encode().toByteArray(Charsets.UTF_8)
        val digest = SessionSourceArchive.write(archive, bytes)

        val first = SessionSourceArchiveNormalizer.normalize(archive, digest)
        val second = SessionSourceArchiveNormalizer.normalize(archive, digest)

        assertEquals(first.toJson(), second.toJson())
        assertEquals(first.planSha256, second.planSha256)
    }

    @Test
    fun `editing a JSON report cannot mutate its source plan or later reports`() {
        val archive = directory.resolve("isolated.json")
        val digest = SessionSourceArchive.write(archive, fixture().encode().toByteArray(Charsets.UTF_8))
        val plan = SessionSourceArchiveNormalizer.normalize(archive, digest)
        val original = plan.toJson().copy()

        val edited = plan.toJson()
        edited.getJsonArray("clients").getJsonObject(0).getJsonArray("sourceRecordIds").set(0, "changed")
        edited.getJsonArray("clients").getJsonObject(0).getJsonArray("evidenceIds").set(0, "invented")
        edited.getJsonArray("blockedReasons").set(0, "ADMITTED")
        edited.put("normalizedClientIds", JsonArray().add("alpha"))

        assertEquals(original, plan.toJson())
        assertEquals(listOf("raw-alpha", "raw-alpha-2"), plan.clients.first().sourceRecordIds)
        assertTrue(plan.normalizedClientIds.isEmpty())
        assertThrows(UnsupportedOperationException::class.java) {
            (plan.clients as MutableList).clear()
        }
        assertThrows(UnsupportedOperationException::class.java) {
            (plan.clients.first().sourceRecordIds as MutableList)[0] = "changed"
        }
    }

    @Test
    fun `report digest binds the entire published body and archive bytes`() {
        val archive = directory.resolve("digest.json")
        val document = fixture()
        val digest = SessionSourceArchive.write(archive, document.encode().toByteArray(Charsets.UTF_8))
        val plan = SessionSourceArchiveNormalizer.normalize(archive, digest)
        val reportBody = plan.toJson().copy().also { it.remove("planSha256") }

        assertEquals(sha(reportBody.encode().toByteArray(Charsets.UTF_8)), plan.planSha256)
        val reformatted = directory.resolve("reformatted.json")
        val differentDigest = SessionSourceArchive.write(reformatted, document.encodePrettily().toByteArray(Charsets.UTF_8))
        assertNotEquals(plan.planSha256, SessionSourceArchiveNormalizer.normalize(reformatted, differentDigest).planSha256)
    }

    @Test
    fun `archive mutation is rejected before a normalization plan is created`() {
        val archive = directory.resolve("mutated.json")
        val original = fixture().encode().toByteArray(Charsets.UTF_8)
        val digest = SessionSourceArchive.write(archive, original)
        Files.write(archive, fixture().put("format", 1).encodePrettily().toByteArray(Charsets.UTF_8))

        assertThrows(IllegalArgumentException::class.java) {
            SessionSourceArchiveNormalizer.normalize(archive, digest)
        }
    }

    @Test
    fun `CLI writes a new report and refuses to overwrite an existing report`() {
        val archive = directory.resolve("cli-source.json")
        val digest = SessionSourceArchive.write(archive, fixture().encode().toByteArray(Charsets.UTF_8))
        val report = directory.resolve("plan.json")
        val args = arrayOf("normalize-archive", "--archive", archive.toString(), "--sha256", digest,
            "--report", report.toString())

        val result = SessionSourceArchiveNormalizer.run(args)

        assertTrue(Files.exists(report))
        assertEquals(result, JsonObject(Files.readString(report)))
        val reportBytes = Files.readAllBytes(report)
        assertThrows(IllegalArgumentException::class.java) {
            SessionSourceArchiveNormalizer.run(args)
        }
        assertEquals(reportBytes.toList(), Files.readAllBytes(report).toList())
        assertEquals(setOf("cli-source.json", "plan.json"), directoryEntries())
    }

    @Test
    fun `malformed CLI arguments do not publish a report`() {
        val archive = directory.resolve("cli-invalid-source.json")
        val digest = SessionSourceArchive.write(archive, fixture().encode().toByteArray(Charsets.UTF_8))
        val report = directory.resolve("invalid-plan.json")
        val validPrefix = arrayOf("normalize-archive", "--archive", archive.toString(), "--sha256", digest,
            "--report", report.toString())
        val invalidArguments = listOf(
            validPrefix.copyOfRange(0, validPrefix.lastIndex),
            validPrefix.copyOf().also { it[1] = "--unknown" },
            validPrefix.copyOf().also { it[3] = "" },
            arrayOf("normalize-archive", "--archive", archive.toString(), "--report", report.toString(),
                "--report", report.resolveSibling("other.json").toString())
        )

        invalidArguments.forEach { arguments ->
            assertThrows(IllegalArgumentException::class.java) {
                SessionSourceArchiveNormalizer.run(arguments)
            }
            assertFalse(Files.exists(report))
        }
        assertEquals(setOf("cli-invalid-source.json"), directoryEntries())
    }

    @Test
    fun `normalizer leaves archive and workspace state untouched`() {
        val archive = directory.resolve("no-side-effects.json")
        val bytes = fixture().encode().toByteArray(Charsets.UTF_8)
        val digest = SessionSourceArchive.write(archive, bytes)
        val before = Files.readAllBytes(archive).toList()
        val beforeEntries = directoryEntries()

        SessionSourceArchiveNormalizer.normalize(archive, digest)

        assertEquals(before, Files.readAllBytes(archive).toList())
        assertEquals(beforeEntries, directoryEntries())
    }

    private fun directoryEntries(): Set<String> = Files.list(directory).use { stream ->
        stream.map { it.fileName.toString() }.toList().toSet()
    }

    private fun fixture(): JsonObject {
        val caches = JsonArray()
        val recordEntries = listOf(
            Triple("zeta", "raw-zeta", "zeta"),
            Triple("alpha", "raw-alpha-2", "alpha"),
            Triple("alpha", "raw-alpha", "cut")
        )
        val clients = listOf("zeta" to listOf("raw-zeta"), "alpha" to listOf("raw-alpha-2", "raw-alpha"))
        listOf("CLIENTS", "SESSIONS", "SUBSCRIPTIONS", "INFLIGHT_MESSAGES").forEachIndexed { index, role ->
            val name = "cache-$index"
            val records = JsonArray()
            if (index == 0) {
                recordEntries.forEach { (clientId, recordId, _) ->
                    records.add(JsonObject().put("id", recordId).put("clientId", clientId)
                        .put("key", JsonArray().add("string").add(recordId))
                        .put("value", JsonArray().add("object").add("legacy.Client")
                            .add(JsonArray().add(JsonArray().add("id").add("java.lang.String")
                                .add(JsonArray().add("string").add(clientId))))))
                }
            }
            val configuration = if (index == 0) JsonArray().add("object")
                .add("org.apache.ignite.configuration.CacheConfiguration")
                .add(JsonArray().add(JsonArray().add("name").add("java.lang.String")
                    .add(JsonArray().add("string").add(name))))
            else JsonArray().add("null")
            caches.add(JsonObject().put("role", role).put("name", name).put("exists", index == 0)
                .put("configuration", configuration).put("recordCount", records.size()).put("records", records))
        }
        val evidence = "synthetic immutable cut".toByteArray(Charsets.UTF_8)
        return JsonObject().put("format", 1)
            .put("source", JsonObject().put("writerCommit", "ab".repeat(20))
                .put("writerArtifactSha256", "cd".repeat(32)).put("schemaId", "synthetic-v1")
                .put("cutId", "cut-1").put("evidence", JsonArray().add("cut-evidence")))
            .put("evidence", JsonArray().add(JsonObject().put("id", "cut-evidence").put("kind", "IMMUTABLE_CUT")
                .put("sha256", sha(evidence)).put("bytes", java.util.Base64.getEncoder().encodeToString(evidence)))
                .add(JsonObject().put("id", "alpha-evidence").put("kind", "PROTOCOL")
                    .put("sha256", sha("alpha evidence".toByteArray())).put("bytes",
                        java.util.Base64.getEncoder().encodeToString("alpha evidence".toByteArray())))
                .add(JsonObject().put("id", "zeta-evidence").put("kind", "PROTOCOL")
                    .put("sha256", sha("zeta evidence".toByteArray())).put("bytes",
                        java.util.Base64.getEncoder().encodeToString("zeta evidence".toByteArray()))))
            .put("caches", caches)
            .put("clients", JsonArray(clients.map { (clientId, recordIds) ->
                JsonObject().put("clientId", clientId).put("action", "IMPORT").put("reason", "proposal")
                    .put("records", JsonArray(recordIds))
                    .put("evidence", if (clientId == "alpha") JsonArray().add("cut-evidence").add("alpha-evidence")
                    else JsonArray().add("zeta-evidence"))
            }))
    }

    private fun sha(bytes: ByteArray): String =
        HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
}
