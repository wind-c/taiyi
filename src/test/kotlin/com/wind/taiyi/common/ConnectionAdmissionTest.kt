package com.wind.taiyi.common

import com.wind.taiyi.config.MqttServerConfig
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class ConnectionAdmissionTest {
    @Test
    fun `concurrent CONNECT attempts cannot exceed the shared node capacity`() {
        val manager = manager(3)
        val start = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(16)
        try {
            val attempts = (1..16).map {
                executor.submit(Callable {
                    check(start.await(5, TimeUnit.SECONDS))
                    manager.tryAcquireConnection()
                })
            }
            start.countDown()
            val admitted = attempts.mapNotNull { it.get(5, TimeUnit.SECONDS) }

            assertEquals(3, admitted.size)
            assertNull(manager.tryAcquireConnection())
            admitted.forEach { it.finishHandshake() }
            assertEquals(3, (1..4).mapNotNull { manager.tryAcquireConnection() }.size)
        } finally {
            start.countDown()
            executor.shutdownNow()
        }
    }

    @Test
    fun `client completion retains its slot until the handshake physical work drains`() = runBlocking {
        val manager = manager(1)
        val admission = requireNotNull(manager.tryAcquireConnection())
        val clientJob = Job()
        admission.attachClient(client(clientJob))

        clientJob.complete()
        assertNull(manager.tryAcquireConnection())
        admission.finishHandshake()
        admission.finishHandshake()

        assertNotNull(manager.tryAcquireConnection())
        assertNull(manager.tryAcquireConnection(), "Repeated completion must not release a second permit")
    }

    @Test
    fun `completed handshake retains its slot until all client children finish`() = runBlocking {
        val manager = manager(1)
        val admission = requireNotNull(manager.tryAcquireConnection())
        val clientJob = Job()
        val physicalSave = Job(clientJob)
        admission.attachClient(client(clientJob))

        admission.finishHandshake()
        clientJob.complete()
        assertNull(manager.tryAcquireConnection(), "A finishing actor still owns its final snapshot")
        physicalSave.complete()
        clientJob.join()

        assertNotNull(manager.tryAcquireConnection())
        assertNull(manager.tryAcquireConnection())
    }

    @Test
    fun `already completed client and rejected handshake release their permits exactly once`() {
        val manager = manager(1)
        val completed = Job().apply { complete() }
        val admission = requireNotNull(manager.tryAcquireConnection())
        admission.attachClient(client(completed))
        admission.finishHandshake()
        val rejected = requireNotNull(manager.tryAcquireConnection())
        rejected.finishHandshake()
        rejected.finishHandshake()

        assertNotNull(manager.tryAcquireConnection())
        assertNull(manager.tryAcquireConnection())
    }

    private fun manager(capacity: Int) = ClientManager(
        MqttServerConfig.fromJson(JsonObject().put("maxConnections", capacity))
    )

    private fun client(job: Job) = mockk<MqttClient> {
        every { clientScope } returns CoroutineScope(job)
    }
}
