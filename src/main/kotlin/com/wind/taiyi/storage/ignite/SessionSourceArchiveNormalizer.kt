package com.wind.taiyi.storage.ignite

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat

/** A source-client proposal carried into a normalized plan without decoding its values. */
data class ArchiveNormalizationClient(
    val clientId: String,
    val action: String,
    val sourceRecordIds: List<String>,
    val evidenceIds: List<String>
)

/**
 * A bounded plan artifact. It is deliberately blocked until a fixed legacy
 * writer decoder and external provenance admission are supplied.
 */
class ArchiveNormalizationPlan internal constructor(
    val archiveSha256: String,
    val writerCommit: String,
    val writerArtifactSha256: String,
    val schemaId: String,
    val cutId: String,
    clients: List<ArchiveNormalizationClient>
) {
    val scope: String = SessionSourceArchiveNormalizer.SCOPE
    val clients: List<ArchiveNormalizationClient> = java.util.List.copyOf(clients.map { client ->
        client.copy(sourceRecordIds = java.util.List.copyOf(client.sourceRecordIds),
            evidenceIds = java.util.List.copyOf(client.evidenceIds))
    })
    val normalizedClientIds: List<String> = emptyList()
    val blockedReasons: List<String> = java.util.List.of(
        "NO_TRUSTED_LEGACY_DECODER:$schemaId", "SOURCE_PROVENANCE_NOT_ADMITTED"
    )
    val planSha256: String = HexFormat.of().formatHex(
        MessageDigest.getInstance("SHA-256").digest(body().encode().toByteArray(Charsets.UTF_8))
    )

    fun toJson(): JsonObject = body().put("planSha256", planSha256)

    private fun body(): JsonObject = JsonObject()
        .put("scope", scope)
        .put("archiveSha256", archiveSha256)
        .put("writerCommit", writerCommit)
        .put("writerArtifactSha256", writerArtifactSha256)
        .put("schemaId", schemaId)
        .put("cutId", cutId)
        .put("clients", JsonArray(clients.map { client ->
            JsonObject().put("clientId", client.clientId).put("action", client.action)
                .put("sourceRecordIds", JsonArray(ArrayList(client.sourceRecordIds)))
                .put("evidenceIds", JsonArray(ArrayList(client.evidenceIds)))
        }))
        .put("normalizedClientIds", JsonArray(ArrayList(normalizedClientIds)))
        .put("blockedReasons", JsonArray(ArrayList(blockedReasons)))
}

/**
 * Creates a deterministic proposal from a validated typed archive.
 * No typed source value is mapped to a V2 model in this slice.
 */
object SessionSourceArchiveNormalizer {
    const val SCOPE = "normalized-plan-only"
    private val options = setOf("--archive", "--sha256", "--report")

    fun normalize(path: Path, expectedSha256: String): ArchiveNormalizationPlan {
        val archive = SessionSourceArchive.read(path, expectedSha256)
        val source = archive.getJsonObject("source")
        val clients = archive.getJsonArray("clients").map { raw ->
            val client = raw as JsonObject
            ArchiveNormalizationClient(
                clientId = client.getString("clientId"),
                action = client.getString("action"),
                sourceRecordIds = client.getJsonArray("records").map { it as String }.sorted(),
                evidenceIds = client.getJsonArray("evidence").map { it as String }.sorted()
            )
        }.sortedBy { it.clientId }
        return ArchiveNormalizationPlan(
            archiveSha256 = expectedSha256,
            writerCommit = source.getString("writerCommit"),
            writerArtifactSha256 = source.getString("writerArtifactSha256"),
            schemaId = source.getString("schemaId"),
            cutId = source.getString("cutId"),
            clients = clients
        )
    }

    fun run(args: Array<String>): JsonObject {
        require(args.size == 7 && args[0] == "normalize-archive") {
            "Usage: normalize-archive --archive FILE --sha256 HEX --report NEW_FILE"
        }
        val values = linkedMapOf<String, String>()
        args.drop(1).chunked(2).forEach { (option, value) ->
            require(option in options && value.isNotBlank() && values.putIfAbsent(option, value) == null) {
                "Unknown, duplicate or empty archive option: $option"
            }
        }
        require(values.keys == options) { "Archive normalization requires every option exactly once" }
        val report = newTarget(Path.of(values.getValue("--report")))
        val result = normalize(Path.of(values.getValue("--archive")), values.getValue("--sha256")).toJson()
        publish(report, result.encodePrettily().toByteArray(Charsets.UTF_8))
        return result
    }

    @JvmStatic
    fun main(args: Array<String>) { run(args) }

    private fun newTarget(path: Path): Path = path.toAbsolutePath().normalize().also {
        require(!Files.exists(it, LinkOption.NOFOLLOW_LINKS)) { "Plan output already exists: $it" }
        require(Files.isDirectory(it.parent)) { "Plan output parent must be an existing directory" }
    }

    private fun publish(target: Path, content: ByteArray) {
        val temporary = Files.createTempFile(target.parent, ".taiyi-session-plan-", ".tmp")
        try {
            Files.newOutputStream(temporary).use { it.write(content) }
            Files.move(temporary, target)
        } catch (failure: Throwable) {
            runCatching { Files.deleteIfExists(temporary) }
                .onFailure { if (it !== failure) failure.addSuppressed(it) }
            throw failure
        }
    }

}
