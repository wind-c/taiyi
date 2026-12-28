package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.ignite.IgniteClientStorage
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

/**
 * Test class for IgniteClientStorage
 * Inherits common Ignite test setup from AbstractIgniteTest
 */
class IgniteClientStorageTest : AbstractIgniteTest() {
  private lateinit var storage: IgniteClientStorage

  private val clientCache = CacheConfig(
    name = "CLIENTS",
    cacheMode = "PARTITIONED",
    backups = 0,
    atomicityMode = "ATOMIC",
    writeSynchronizationMode = "PRIMARY_SYNC",
    statisticsEnabled = true,
    indexedTypes = emptyList(),
    expiryPolicy = null,
    evictionPolicy = null
  )

  override fun getTestSuffix() = "client-storage"

  override fun afterStart() {
    storage = IgniteClientStorage(ignite, clientCache)
  }

  override fun beforeCleanup() {
    storage.cache.clear()
  }

  @Test
  fun `test saveClient creates new client`() {
    val client = ClientRecord(
      id = "client-test-1",
      isConnected = false,
      nodeId = "node-1",
      deviceType = "sensor",
      deviceModel = "model-a",
      firmwareVersion = "1.0.0"
    )

    val result = storage.saveClient(client)
    assertTrue(result)

    val retrieved = storage.getClient("client-test-1")
    assertNotNull(retrieved)
    assertEquals("client-test-1", retrieved!!.id)
    assertEquals("node-1", retrieved.nodeId)
    assertEquals("sensor", retrieved.deviceType)
  }

  @Test
  fun `test getClient returns null for non-existent client`() {
    val result = storage.getClient("nonexistent")
    assertNull(result)
  }

  @Test
  fun `test join sets client connected`() {
    val client = ClientRecord(
      id = "client-join-1",
      isConnected = false
    )

    storage.saveClient(client)
    val result = storage.join("client-join-1")
    assertTrue(result)

    val retrieved = storage.getClient("client-join-1")
    assertNotNull(retrieved)
    assertTrue(retrieved!!.isConnected)
  }

  @Test
  fun `test leave sets client disconnected`() {
    val client = ClientRecord(
      id = "client-leave-1",
      isConnected = true,
      nodeId = "node-1"
    )

    storage.saveClient(client)
    val result = storage.leave("client-leave-1")
    assertTrue(result)

    val retrieved = storage.getClient("client-leave-1")
    assertNotNull(retrieved)
    assertFalse(retrieved!!.isConnected)
  }

  @Test
  fun `test getAllClients returns all clients`() {
    val clients = listOf(
      ClientRecord(
        id = "client-all-1",
        isConnected = true,
        nodeId = "node-a",
        deviceType = "type-a",
        deviceModel = "model-a",
        firmwareVersion = "1.0.0"
      ),
      ClientRecord(
        id = "client-all-2",
        isConnected = false,
        nodeId = "node-b",
        deviceType = "type-b",
        deviceModel = "model-b",
        firmwareVersion = "2.0.0"
      ),
      ClientRecord(
        id = "client-all-3",
        isConnected = true,
        nodeId = "node-c",
        deviceType = "type-c",
        deviceModel = "model-c",
        firmwareVersion = "3.0.0"
      )
    )

    clients.forEach { storage.saveClient(it) }

    val allClients = storage.getAllClients()
    assertEquals(3, allClients.size)

    val client1 = allClients.find { it.id == "client-all-1" }
    assertNotNull(client1)
    assertEquals("node-a", client1!!.nodeId)
    assertTrue(client1.isConnected)
    assertEquals("type-a", client1.deviceType)

    val client2 = allClients.find { it.id == "client-all-2" }
    assertNotNull(client2)
    assertEquals("node-b", client2!!.nodeId)
    assertFalse(client2.isConnected)
    assertEquals("type-b", client2.deviceType)

    val client3 = allClients.find { it.id == "client-all-3" }
    assertNotNull(client3)
    assertEquals("node-c", client3!!.nodeId)
    assertTrue(client3.isConnected)
    assertEquals("type-c", client3.deviceType)
  }

  @Test
  fun `test getAllClients returns empty list when no clients`() {
    val allClients = storage.getAllClients()
    assertTrue(allClients.isEmpty())
  }

  @Test
  fun `test persistence after restart`() {
    val client = ClientRecord(
      id = "client-persist-1",
      isConnected = true,
      nodeId = "node-persist",
      deviceType = "sensor",
      deviceModel = "model-p",
      firmwareVersion = "1.0.0"
    )

    restartIgniteAndVerifyPersistence(
      setupBlock = {
        storage.saveClient(client)
      },
      verificationBlock = {
        val retrieved = storage.getClient("client-persist-1")
        assertNotNull(retrieved)
        assertEquals("client-persist-1", retrieved!!.id)
        assertEquals("node-persist", retrieved.nodeId)
      }
    )
  }
}