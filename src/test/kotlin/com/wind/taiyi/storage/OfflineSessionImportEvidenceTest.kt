package com.wind.taiyi.storage

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class OfflineSessionImportEvidenceTest {
    @Test
    fun `inventory digest matches independently calculated binary vector`() {
        // Python hashlib SHA-256 over UTF-8 text prefixed by struct.pack('>I', byteLength),
        // followed by struct.pack('>qqqqq', 1, 2, 3, 4, 5); no production encoder is used.
        assertEquals(
            "86439155a4af7861a2661abc976dbef4f44b45a25fe8fbaaf0e04da40fbae31b",
            OfflineSessionImportEvidence.inventoryDigest(OfflineSessionImportInventory(1, 2, 3, 4, 5))
        )
    }

    @Test
    fun `inventory digest is deterministic and binds every observed count`() {
        val inventory = OfflineSessionImportInventory(1, 2, 3, 4, 5)
        assertEquals(
            OfflineSessionImportEvidence.inventoryDigest(inventory),
            OfflineSessionImportEvidence.inventoryDigest(inventory.copy())
        )
        assertNotEquals(
            OfflineSessionImportEvidence.inventoryDigest(inventory),
            OfflineSessionImportEvidence.inventoryDigest(inventory.copy(outbound = 5))
        )
    }

    @Test
    fun `inventory digest rejects negative observations`() {
        assertThrows(IllegalArgumentException::class.java) {
            OfflineSessionImportEvidence.inventoryDigest(OfflineSessionImportInventory(-1, 0, 0, 0, 1))
        }
    }

    @ParameterizedTest(name = "inventory digest binds {0}")
    @ValueSource(strings = ["headers", "subscriptions", "inbound", "outbound", "topologyVersion"])
    fun `changing any inventory field changes its digest`(field: String) {
        val original = OfflineSessionImportInventory(1, 2, 3, 4, 5)
        val changed = when (field) {
            "headers" -> original.copy(headers = 2)
            "subscriptions" -> original.copy(subscriptions = 3)
            "inbound" -> original.copy(inbound = 4)
            "outbound" -> original.copy(outbound = 5)
            "topologyVersion" -> original.copy(topologyVersion = 6)
            else -> error("Unknown inventory field: $field")
        }

        assertNotEquals(OfflineSessionImportEvidence.inventoryDigest(original),
            OfflineSessionImportEvidence.inventoryDigest(changed), field)
    }

    @ParameterizedTest(name = "inventory digest rejects negative {0}")
    @ValueSource(strings = ["headers", "subscriptions", "inbound", "outbound", "topologyVersion"])
    fun `every negative inventory field is rejected`(field: String) {
        val original = OfflineSessionImportInventory(0, 0, 0, 0, 0)
        val invalid = when (field) {
            "headers" -> original.copy(headers = -1)
            "subscriptions" -> original.copy(subscriptions = -1)
            "inbound" -> original.copy(inbound = -1)
            "outbound" -> original.copy(outbound = -1)
            "topologyVersion" -> original.copy(topologyVersion = -1)
            else -> error("Unknown inventory field: $field")
        }

        assertThrows(IllegalArgumentException::class.java) {
            OfflineSessionImportEvidence.inventoryDigest(invalid)
        }
    }

    @Test
    fun `receipt digest matches independent vectors including UTF8 byte lengths and empty input`() {
        // Calculated with Python hashlib/struct, prefixing every UTF-8 value with its big-endian
        // 32-bit byte length. The version string is first, then each sorted client's four strings.
        assertEquals("27279fa8c93864f90df366554062f577371b291b2eea1af715caa546fbedf06f",
            OfflineSessionImportEvidence.receiptDigest(linkedMapOf(
                "b" to receipt("import-b", "b"), "a" to receipt("import-a", "a"))))
        assertEquals("45ec0043592b7b2d9c2d09cbf0737db348cd8d50cf6f5b7d7abd2fa90e73edf5",
            OfflineSessionImportEvidence.receiptDigest(mapOf(
                "设备😀" to OfflineSessionImportReceipt("迁移", "a".repeat(64), "b".repeat(64)))))
        assertEquals("8e51b0affb9568076890ccb3f397b7be439ef0b9c0b4fc60e30d0b250a0e56dc",
            OfflineSessionImportEvidence.receiptDigest(emptyMap()))
    }

    @ParameterizedTest(name = "receipt digest binds {0}")
    @ValueSource(strings = ["clientId", "importId", "sourceDigest", "dataDigest"])
    fun `changing any receipt field changes its digest`(field: String) {
        val original = OfflineSessionImportReceipt("import", "a".repeat(64), "b".repeat(64))
        val changed = when (field) {
            "clientId" -> mapOf("other-device" to original)
            "importId" -> mapOf("device" to original.copy(importId = "other-import"))
            "sourceDigest" -> mapOf("device" to original.copy(sourceDigest = "c".repeat(64)))
            "dataDigest" -> mapOf("device" to original.copy(dataDigest = "c".repeat(64)))
            else -> error("Unknown receipt field: $field")
        }

        assertNotEquals(OfflineSessionImportEvidence.receiptDigest(mapOf("device" to original)),
            OfflineSessionImportEvidence.receiptDigest(changed), field)
    }

    @Test
    fun `receipt digest is independent of map iteration order`() {
        val first = linkedMapOf(
            "b" to receipt("import-b", "b"),
            "a" to receipt("import-a", "a")
        )
        val second = linkedMapOf("a" to receipt("import-a", "a"), "b" to receipt("import-b", "b"))
        assertEquals(
            OfflineSessionImportEvidence.receiptDigest(first),
            OfflineSessionImportEvidence.receiptDigest(second)
        )
        assertNotEquals(
            OfflineSessionImportEvidence.receiptDigest(first),
            OfflineSessionImportEvidence.receiptDigest(first + ("c" to receipt("import-c", "c")))
        )
    }

    @Test
    fun `receipt digest rejects malformed evidence`() {
        assertThrows(IllegalArgumentException::class.java) {
            OfflineSessionImportEvidence.receiptDigest(
                mapOf("device" to OfflineSessionImportReceipt("import", "not-a-sha", "b".repeat(64)))
            )
        }
    }

    @Test
    fun `receipt digest rejects malformed unicode identities`() {
        assertThrows(IllegalArgumentException::class.java) {
            OfflineSessionImportEvidence.receiptDigest(
                mapOf("\uD800" to receipt("import", "a"))
            )
        }
    }

    @ParameterizedTest(name = "receipt digest rejects unpaired surrogate in {0}")
    @ValueSource(strings = ["client-high", "client-low", "import-high", "import-low"])
    fun `both identity fields reject unpaired high and low surrogates`(scenario: String) {
        val invalid = if (scenario.endsWith("high")) "\uD800" else "\uDC00"
        val clientId = if (scenario.startsWith("client")) invalid else "device"
        val importId = if (scenario.startsWith("import")) invalid else "import"

        assertThrows(IllegalArgumentException::class.java) {
            OfflineSessionImportEvidence.receiptDigest(mapOf(clientId to receipt(importId, "a")))
        }
    }

    private fun receipt(importId: String, seed: String) =
        OfflineSessionImportReceipt(importId, seed.repeat(64), seed.repeat(64))
}
