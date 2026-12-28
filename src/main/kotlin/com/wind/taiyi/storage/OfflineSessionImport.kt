package com.wind.taiyi.storage

import com.wind.taiyi.common.InflightMessage
import java.io.DataOutputStream
import java.io.Serializable
import java.io.OutputStream
import java.security.DigestOutputStream
import java.security.MessageDigest
import java.util.HexFormat

/**
 * Normalized maintenance input. The caller must separately verify the immutable source archive,
 * protocol, expiry units, actual close time and Will settlement; these fields are not that proof.
 * A null sessionId imports client metadata only. Importing does not authorize broker startup.
 * This atomic entry point accepts at most 1000 children and 16 MiB of canonical data per client.
 */
data class OfflineSessionImport(
    val importId: String,
    val sourceDigest: String,
    val client: ClientRecord,
    val sessionId: String?,
    val protocolVersion: Int,
    val expiryIntervalSeconds: Long,
    val closedAtMillis: Long,
    val willSettled: Boolean,
    val subscriptions: List<SubscriptionRecord> = emptyList(),
    val inbound: List<InflightMessage> = emptyList(),
    val outbound: List<InflightMessage> = emptyList()
)

/** Per-client provenance; a global verified migration COMPLETE receipt remains a separate gate. */
data class OfflineSessionImportReceipt(
    val importId: String,
    val sourceDigest: String,
    val dataDigest: String
) : Serializable

/** Physical V2 record counts observed during an offline maintenance inspection. */
data class OfflineSessionImportInventory(
    val headers: Long,
    val subscriptions: Long,
    val inbound: Long,
    val outbound: Long,
    val topologyVersion: Long
)

/**
 * Deterministic evidence digests used by the maintenance control plane.
 * These bind the observed counts and receipt contents; they do not prove that
 * the source writer was stopped or that the source archive was complete.
 */
object OfflineSessionImportEvidence {
    private val sha256 = Regex("[0-9a-f]{64}")

    fun inventoryDigest(inventory: OfflineSessionImportInventory): String = digest {
        require(inventory.headers >= 0 && inventory.subscriptions >= 0 && inventory.inbound >= 0 &&
            inventory.outbound >= 0 && inventory.topologyVersion >= 0) {
            "Inventory counts and topology version must not be negative"
        }
        string("taiyi.offline-session-inventory-v1")
        long(inventory.headers)
        long(inventory.subscriptions)
        long(inventory.inbound)
        long(inventory.outbound)
        long(inventory.topologyVersion)
    }

    fun receiptDigest(receipts: Map<String, OfflineSessionImportReceipt>): String = digest {
        string("taiyi.offline-session-receipts-v1")
        receipts.toSortedMap().forEach { (clientId, receipt) ->
            require(clientId.isNotBlank() && receipt.importId.isNotBlank()) {
                "Receipt identities must not be blank"
            }
            require(receipt.sourceDigest.matches(sha256) && receipt.dataDigest.matches(sha256)) {
                "Receipt digests must be lowercase SHA-256 hex"
            }
            string(clientId)
            string(receipt.importId)
            string(receipt.sourceDigest)
            string(receipt.dataDigest)
        }
    }

    private fun digest(block: DigestWriter.() -> Unit): String = DigestWriter().apply(block).finish()

    private class DigestWriter {
        private val digest = MessageDigest.getInstance("SHA-256")
        private val output = DataOutputStream(DigestOutputStream(OutputStream.nullOutputStream(), digest))

        fun string(value: String) {
            require(wellFormedUnicode(value)) { "Evidence text contains malformed Unicode" }
            val bytes = value.toByteArray(Charsets.UTF_8)
            require(bytes.size <= Int.MAX_VALUE) { "Evidence string is too large" }
            output.writeInt(bytes.size)
            output.write(bytes)
        }

        fun long(value: Long) = output.writeLong(value)

        fun finish(): String {
            output.flush()
            return HexFormat.of().formatHex(digest.digest())
        }

        private fun wellFormedUnicode(value: String): Boolean {
            var index = 0
            while (index < value.length) {
                val character = value[index++]
                if (Character.isHighSurrogate(character)) {
                    if (index >= value.length || !Character.isLowSurrogate(value[index++])) return false
                } else if (Character.isLowSurrogate(character)) {
                    return false
                }
            }
            return true
        }
    }
}
