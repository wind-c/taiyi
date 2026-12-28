package com.wind.taiyi.support

import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SubscriptionRecord
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID

class OwnedSessionTestStoreTest {
    @TempDir
    lateinit var workDirectory: Path

    @Test
    fun `native maintenance preserves the fixture node current owner and allows subscriptions`() {
        val nodeId = "application-test-node"
        OwnedSessionTestStore(nodeId, workDirectory).use { fixture ->
            val storage = fixture.owned
            val connected = storage.activate(storage.beginConnect(SessionConnectRequest(
                "subscriber", nodeId, fixture.nodeBootId, UUID.randomUUID().toString(),
                4, false, 0xFFFFFFFFL
            )))

            val compensatedOwners = storage.openMaintenance().use { maintenance ->
                (1..3).sumOf { maintenance.step(1, 1, 1).compensatedOwners }
            }

            assertEquals(0, compensatedOwners, "The fixture's current node must be present in Ignite membership")
            assertTrue(storage.snapshot(connected.owner).online)
            storage.subscribe(connected.owner, listOf(SubscriptionRecord(
                "subscriber:retained/topic", "subscriber", "retained/topic", 1, nodeId, "retained"
            )))
            assertEquals(connected.owner, storage.currentSubscription(connected.owner, "retained/topic")?.sessionOwner)
        }
    }
}
