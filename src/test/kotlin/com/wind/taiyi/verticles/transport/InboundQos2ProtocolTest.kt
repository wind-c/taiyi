package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.exception.StorageQuotaDimension
import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.StorageQuotaResource
import com.wind.taiyi.storage.InboundQos2Receipt
import com.wind.taiyi.storage.InboundQos2State
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.PublicationCapacityExceededException
import com.wind.taiyi.storage.PublicationClaimBatch
import com.wind.taiyi.storage.ReleasedPublication
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionMaintenanceResult
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.Message
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.codes.MqttPubAckReasonCode
import io.vertx.mqtt.messages.codes.MqttPubCompReasonCode
import io.vertx.mqtt.messages.codes.MqttPubRecReasonCode
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/** Protocol responses at the owned storage and local EventBus boundaries. */
class InboundQos2ProtocolTest {
    private lateinit var vertx: Vertx
    private lateinit var scope: CoroutineScope
    private lateinit var endpoint: MqttEndpoint
    private lateinit var client: MqttClient
    private lateinit var storage: StorageManager
    private lateinit var owned: OwnedSessionStorage
    private lateinit var clientManager: ClientManager
    private lateinit var processor: MqttMessageProcessor
    private lateinit var receipt: InboundQos2Receipt
    private lateinit var released: ReleasedPublication
    private var rejectReceives = false
    private var rejectReleases = false
    private lateinit var restoreGlobals: () -> Unit

    @BeforeEach
    fun setUp() {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNodeId = runCatching { Application.nodeId }.getOrNull()
        val previousRegistry = runCatching { Application.handlerRegistry }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousCluster = Application.isCluster
        restoreGlobals = {
            previousConfig?.let { Application.config = it }
            previousNodeId?.let { Application.nodeId = it }
            if (previousRegistry != null) Application.handlerRegistry = previousRegistry
            else Application.handlerRegistry.clearAll()
            previousTree?.let { Application.subTreeManager = it }
            Application.isCluster = previousCluster
        }
        vertx = Vertx.vertx()
        scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "qos2-protocol-test"
        Application.handlerRegistry = HandlerRegistry()
        Application.isCluster = false
        Application.subTreeManager = mockk<SubscriptionTreeManager>(relaxed = true)
        storage = mockk(relaxed = true)
        owned = mockk(relaxed = true)
        every { storage.ownedSessionStorage } returns owned
        clientManager = mockk(relaxed = true)
        endpoint = mockk(relaxed = true)
        every { endpoint.clientIdentifier() } returns "publisher"
        every { endpoint.protocolVersion() } returns 4
        every { endpoint.isConnected } returns true
        every { endpoint.isCleanSession } returns false
        every { endpoint.connectProperties() } returns MqttProperties()
        every { endpoint.will() } returns null
        client = MqttClient(endpoint, vertx, NoOpRateLimiter())
        val owner = SessionOwner(client.clientId, "session", 1, Application.nodeId, UUID.randomUUID(), client.connectionId)
        client.bindSessionOwner(owner, owned)
        receipt = InboundQos2Receipt(UUID.randomUUID(), 7, owner, 1_000,
            InboundQos2State.WAITING, JsonPublishMessage.from(message("payload")), PublicationExtensions.EMPTY)
        released = ReleasedPublication("qos2:${receipt.exchangeId}", receipt.exchangeId, owner, receipt.receivedAtMillis)
        every { owned.getInboundQos2Receipt(any(), any()) } returns null
        every { owned.receiveInboundQos2(any(), any(), any(), any(), any()) } answers {
            check(!rejectReceives) { "Receipt commit refused" }
            receipt
        }
        every { owned.releaseInboundQos2(any(), any(), any()) } answers {
            check(!rejectReleases) { "Release commit refused" }
            released
        }
        processor = MqttMessageProcessor(vertx, clientManager, mockk<AuthManager>(relaxed = true),
            storage, Application.config.mqtt, scope)
    }

    @AfterEach
    fun tearDown() {
        try {
            client.cancelScope()
            processor.clear().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)
            scope.cancel()
            vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)
        } finally {
            restoreGlobals()
        }
    }

    @Test
    fun `QoS1 PUBACK follows retained persistence`() = runBlocking(vertx.dispatcher()) {
        var retained = false
        every { storage.retainedMessageStorage.saveRetainedMessage("test/topic", any(), any()) } answers {
            retained = true
        }
        every { endpoint.publishAcknowledge(7) } answers {
            assertTrue(retained, "PUBACK must not precede the retained mutation")
            endpoint
        }

        processor.handlePublish(client, message("retained", retained = true, qos = MqttQoS.AT_LEAST_ONCE))

        assertTrue(retained)
        verify(exactly = 1) { endpoint.publishAcknowledge(7) }
    }

    @Test
    fun `QoS1 publication still reaches rule engine when publisher disconnects before PUBACK`() = runBlocking(vertx.dispatcher()) {
        val ruleId = "qos1-disconnect-rule-${java.util.UUID.randomUUID()}"
        val ruleEvents = CompletableDeferred<JsonObject>()
        val consumer = vertx.eventBus().localConsumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { event ->
            ruleEvents.complete(event.body())
            event.reply("accepted")
        }
        consumer.completion().coAwait()
        com.wind.taiyi.verticles.ruleengine.RuleFactory.create(
            com.wind.taiyi.verticles.ruleengine.rule.RuleConfig(
                ruleId = ruleId,
                name = "qos1 disconnect rule",
                script = "true",
                actionIds = emptyList(),
                conditionType = com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType.SCRIPT
            )
        ).getOrThrow()
        try {
            every { endpoint.isConnected } returns false
            every { endpoint.publishAcknowledge(7) } throws IllegalArgumentException("Connection not accepted yet")

            processor.handlePublish(client, message("fast-disconnect", retained = true, qos = MqttQoS.AT_LEAST_ONCE))

            val bridged = withTimeout(5_000) { ruleEvents.await() }
            assertEquals("test/topic", bridged.getString("topic"))
            assertEquals("fast-disconnect", bridged.getBinary("payload").toString(Charsets.UTF_8))
            verify(exactly = 1) { storage.retainedMessageStorage.saveRetainedMessage("test/topic", any(), any()) }
            verify(exactly = 0) { endpoint.close() }
        } finally {
            com.wind.taiyi.verticles.ruleengine.RuleFactory.remove(ruleId)
            consumer.unregister().coAwait()
        }
    }

    @Test
    fun `QoS1 PUBACK failure while publisher remains connected terminates rule event and closes endpoint`() = runBlocking(vertx.dispatcher()) {
        val ruleId = "qos1-connected-ack-fail-${java.util.UUID.randomUUID()}"
        val ruleEvents = CompletableDeferred<JsonObject>()
        val consumer = vertx.eventBus().localConsumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { event ->
            ruleEvents.complete(event.body())
            event.reply("accepted")
        }
        consumer.completion().coAwait()
        com.wind.taiyi.verticles.ruleengine.RuleFactory.create(
            com.wind.taiyi.verticles.ruleengine.rule.RuleConfig(
                ruleId = ruleId,
                name = "qos1 connected ack fail",
                script = "true",
                actionIds = emptyList(),
                conditionType = com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType.SCRIPT
            )
        ).getOrThrow()
        try {
            every { endpoint.isConnected } returns true
            every { endpoint.publishAcknowledge(7) } throws IllegalStateException("transport failure")

            processor.handlePublish(client, message("ack-fail", qos = MqttQoS.AT_LEAST_ONCE))

            assertNull(withTimeoutOrNull(250) { ruleEvents.await() })
            verify(exactly = 1) { endpoint.close() }
        } finally {
            com.wind.taiyi.verticles.ruleengine.RuleFactory.remove(ruleId)
            consumer.unregister().coAwait()
        }
    }

    @Test
    fun `QoS1 retained persistence refusal never sends PUBACK`() = runBlocking(vertx.dispatcher()) {
        every { storage.retainedMessageStorage.saveRetainedMessage(any(), any(), any()) } throws
            IllegalStateException("retained write refused")

        processor.handlePublish(client, message("retained", retained = true, qos = MqttQoS.AT_LEAST_ONCE))

        verify(exactly = 0) { endpoint.publishAcknowledge(any()) }
        verify(exactly = 1) { endpoint.close() }
    }

    @Test
    fun `QoS1 retained quota refusal never sends PUBACK`() = runBlocking(vertx.dispatcher()) {
        every { storage.retainedMessageStorage.saveRetainedMessage(any(), any(), any()) } throws
            StorageQuotaExceededException(StorageQuotaResource.RETAINED_MESSAGES, 1, 1, 2,
                StorageQuotaDimension.ENTRIES)

        processor.handlePublish(client, message("retained", retained = true, qos = MqttQoS.AT_LEAST_ONCE))

        verify(exactly = 0) { endpoint.publishAcknowledge(any()) }
        verify(exactly = 1) { endpoint.close() }
    }

    @Test
    // 集群分发确认前保留发布者的 QoS 1 交换。
    fun `clustered QoS1 PUBACK waits for the dispatcher to accept the publication`() = runBlocking(vertx.dispatcher()) {
        val request = clusterDistributionRequest()
        val publishing = async(start = CoroutineStart.UNDISPATCHED) {
            processor.handlePublish(client, message("clustered", qos = MqttQoS.AT_LEAST_ONCE))
        }

        val pending = withTimeout(5_000) { request.await() }
        assertNull(pending.body().publicationId)
        verify(exactly = 0) { endpoint.publishAcknowledge(7) }
        assertFalse(publishing.isCompleted)
        pending.reply(EventBusResponse.success().toJsonObject())

        withTimeout(5_000) { publishing.await() }
        verify(exactly = 1) { endpoint.publishAcknowledge(7) }
        verify(exactly = 0) { endpoint.close() }
    }

    @ParameterizedTest
    @CsvSource("4,false", "4,true", "5,false", "5,true")
    // MQTT 3.1.1 和 MQTT 5 都不能把分发失败确认成成功。
    fun `clustered QoS1 dispatch refusal closes the connection without successful PUBACK`(
        protocol: Int, requestFailed: Boolean
    ) = runBlocking(vertx.dispatcher()) {
        client.protocolVersion = protocol
        val request = clusterDistributionRequest()
        val publishing = async {
            processor.handlePublish(client, message("clustered", qos = MqttQoS.AT_LEAST_ONCE))
        }

        val pending = withTimeout(5_000) { request.await() }
        if (requestFailed) {
            pending.fail(503, "Dispatcher is stopping")
        } else {
            pending.reply(EventBusResponse.failure(EventBusResponse.FORWARD_FAILED, "Subscriber delivery refused",
                retryable = true).toJsonObject())
        }

        withTimeout(5_000) { publishing.await() }
        verify(exactly = 0) { endpoint.publishAcknowledge(7) }
        verify(exactly = 0) { endpoint.publishAcknowledge(7, MqttPubAckReasonCode.SUCCESS, any()) }
        verify(exactly = 1) { endpoint.close() }
    }

    @Test
    // QoS 0 不等待跨节点分发回复。
    fun `clustered QoS0 completes without a dispatcher reply`() = runBlocking(vertx.dispatcher()) {
        val request = clusterDistributionRequest()

        withTimeout(5_000) {
            processor.handlePublish(client, message("clustered", qos = MqttQoS.AT_MOST_ONCE))
            assertNull(request.await().replyAddress())
        }

        verify(exactly = 0) { endpoint.close() }
    }

    private suspend fun clusterDistributionRequest(): CompletableDeferred<Message<TransmissiblePublishMessage>> {
        Application.isCluster = true
        val eventBus = vertx.eventBus()
        eventBus.registerDefaultCodec(TransmissiblePublishMessage::class.java, TransmissiblePublishMessageCodec())
        val request = CompletableDeferred<Message<TransmissiblePublishMessage>>()
        val consumer = eventBus.localConsumer<TransmissiblePublishMessage>(EventBusAddress.distributeMessageAddr("local")) {
            request.complete(it)
        }
        withTimeout(5_000) { consumer.completion().coAwait() }
        return request
    }

    @Test
    fun `QoS1 terminated handler tail never sends PUBACK`() = runBlocking(vertx.dispatcher()) {
        Application.handlerRegistry.register(MessageType.PUBLISH, TerminatePublishHandler(), HandlerPosition.LAST)

        processor.handlePublish(client, message("retained", retained = true, qos = MqttQoS.AT_LEAST_ONCE))

        verify(exactly = 0) { endpoint.publishAcknowledge(any()) }
    }

    private class TerminatePublishHandler : StepHandler<MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            context.terminate()
        }
    }

    @Test
    fun `inbound packet identifier never replaces outbound delivery`() = runBlocking(vertx.dispatcher()) {
        val outbound = InflightMessage(7, message("outbound"), MqttQoS.EXACTLY_ONCE, "outbound",
            status = InflightStatus.WAITING_FOR_PUBREC)
        client.addInflightMessage(outbound)

        processor.handlePublish(client, message("inbound"))

        assertSame(outbound, client.getInflightMessage(7))
        verify(exactly = 1) { endpoint.publishReceived(7) }
    }

    @Test
    fun `every duplicate PUBLISH obtains durable receipt acceptance before PUBREC`() = runBlocking(vertx.dispatcher()) {
        val events = mutableListOf<String>()
        var accepted = false
        every { owned.getInboundQos2Receipt(any(), any()) } answers {
            if (accepted) { events += "existing receipt"; receipt } else null
        }
        every { owned.receiveInboundQos2(any(), any(), any(), any(), any()) } answers {
            events += "receipt"
            accepted = true
            receipt
        }
        every { endpoint.publishReceived(7) } answers {
            events += "PUBREC"
            endpoint
        }

        processor.handlePublish(client, message("original"))
        processor.handlePublish(client, message("duplicate", duplicate = true))

        assertEquals(listOf("receipt", "PUBREC", "existing receipt", "PUBREC"), events)
        verify(exactly = 1) { owned.receiveInboundQos2(receipt.sourceOwner, 7, any(), any(), any()) }
        verify(exactly = 2) { endpoint.publishReceived(7) }
        coVerify(exactly = 0) { clientManager.acceptMessageLocally(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `a waiting receipt repeats PUBREC after registry changes without rerunning admission`() = runBlocking(vertx.dispatcher()) {
        val calls = mutableListOf<String>()
        every { owned.getInboundQos2Receipt(any(), any()) } returns null
        Application.handlerRegistry.registerPublishAdmission(CounterHandler("admission", calls), HandlerPosition.FIRST)
        processor.handlePublish(client, message("original"))
        every { owned.getInboundQos2Receipt(receipt.sourceOwner, 7) } returns receipt
        registerCounter(HandlerPosition.FIRST, "new-legacy-plugin", calls)

        processor.handlePublish(client, message("changed-duplicate", duplicate = true))

        verify(exactly = 2) { endpoint.publishReceived(7) }
        verify(exactly = 1) { owned.receiveInboundQos2(any(), any(), any(), any(), any()) }
        verify(exactly = 2) { owned.getInboundQos2Receipt(receipt.sourceOwner, 7) }
        verify(exactly = 0) { endpoint.close() }
        assertEquals(listOf("admission:2"), calls)
    }

    @Test
    fun `duplicate PUBREL acknowledges the same durable acceptance without inline distribution`() = runBlocking(vertx.dispatcher()) {
        processor.handlePublish(client, message("payload"))

        processor.handlePubRel(client, 7)
        processor.handlePubRel(client, 7)

        verify(exactly = 2) { owned.releaseInboundQos2(receipt.sourceOwner, 7, null) }
        verify(exactly = 2) { endpoint.publishComplete(7) }
        coVerify(exactly = 0) { clientManager.acceptMessageLocally(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `committed PUBREL wakes idle publication maintenance`() = runBlocking(vertx.dispatcher()) {
        val idleScan = CompletableDeferred<Unit>()
        val nextScan = CompletableDeferred<Unit>()
        val scanned = AtomicBoolean()
        val maintenance = mockk<SessionMaintenance>(relaxed = true)
        every { owned.openMaintenance() } returns maintenance
        every { maintenance.step(any(), any(), any()) } returns SessionMaintenanceResult(0, 0, 0, 0, 0, 0)
        every { maintenance.claimDuePublications(any(), any(), any(), any()) } answers {
            if (scanned.compareAndSet(false, true)) idleScan.complete(Unit)
            else nextScan.complete(Unit)
            PublicationClaimBatch(emptyList(), 0, false)
        }
        val deployment = vertx.deployVerticle(SessionMaintainVerticle(clientManager, storage, Application.nodeId)).coAwait()
        try {
            processor.handlePublish(client, message("payload"))
            withTimeout(10_000) { idleScan.await() }

            val wokeBeforeNextSweep = withTimeoutOrNull(750) {
                processor.handlePubRel(client, 7)
                nextScan.await()
                true
            }
            assertTrue(wokeBeforeNextSweep == true,
                "A committed QoS 2 release must wake maintenance before its next periodic scan")
            verify(exactly = 1) { endpoint.publishComplete(7) }
        } finally {
            vertx.undeploy(deployment).coAwait()
        }
    }

    @Test
    fun `retained QoS2 side effects are deferred to the durable dispatcher`() = runBlocking(vertx.dispatcher()) {
        processor.handlePublish(client, message("payload", retained = true))
        processor.handlePubRel(client, 7)

        verify(exactly = 0) { storage.retainedMessageStorage.saveRetainedMessage(any(), any(), any()) }
        verify(exactly = 1) { endpoint.publishComplete(7) }
    }

    @Test
    fun `storage refusal never sends a successful PUBREC`() = runBlocking(vertx.dispatcher()) {
        client.protocolVersion = 5
        rejectReceives = true

        processor.handlePublish(client, message("payload"))

        verify(exactly = 0) { endpoint.publishReceived(7) }
        verify(exactly = 1) { endpoint.publishReceived(7, MqttPubRecReasonCode.UNSPECIFIED_ERROR, null) }
    }

    @Test
    fun `MQTT5 publication capacity refusal reports quota exceeded without accepting a receipt`() = runBlocking(vertx.dispatcher()) {
        client.protocolVersion = 5
        every { owned.receiveInboundQos2(any(), any(), any(), any(), any()) } throws
            PublicationCapacityExceededException("Publication capacity exhausted")

        processor.handlePublish(client, message("payload"))

        verify(exactly = 1) { owned.receiveInboundQos2(receipt.sourceOwner, 7, any(), any(), any()) }
        verify(exactly = 1) { endpoint.publishReceived(7, MqttPubRecReasonCode.QUOTA_EXCEEDED, null) }
        verify(exactly = 0) { endpoint.publishReceived(7) }
        verify(exactly = 0) { endpoint.publishReceived(7, MqttPubRecReasonCode.UNSPECIFIED_ERROR, null) }
        verify(exactly = 0) { endpoint.publishAcknowledge(any()) }
        verify(exactly = 0) { endpoint.publishAcknowledge(any(), any(), any()) }
        verify(exactly = 0) { endpoint.close() }
    }

    @Test
    fun `MQTT 311 storage refusal closes connection without PUBREC`() = runBlocking(vertx.dispatcher()) {
        rejectReceives = true

        processor.handlePublish(client, message("payload"))

        verify(exactly = 0) { endpoint.publishReceived(any()) }
        verify(exactly = 1) { endpoint.close() }
    }

    @ParameterizedTest
    @CsvSource("4,0", "4,1", "4,2", "5,0", "5,1", "5,2")
    fun `invalid publication topic uses only the rejection packet permitted by its protocol and QoS`(
        protocol: Int, qos: Int
    ) = runBlocking(vertx.dispatcher()) {
        client.protocolVersion = protocol
        val invalid = MqttPublishMessage.create(7, MqttQoS.valueOf(qos), false, false,
            "invalid/#", Buffer.buffer("payload"), MqttProperties())

        processor.handlePublish(client, invalid)

        verify(exactly = 0) { owned.receiveInboundQos2(any(), any(), any(), any(), any()) }
        verify(exactly = 0) { endpoint.publishReceived(7) }
        verify(exactly = 0) { endpoint.publishAcknowledge(7) }
        if (protocol == 5 && qos == 1) {
            verify(exactly = 1) { endpoint.publishAcknowledge(7,
                io.vertx.mqtt.messages.codes.MqttPubAckReasonCode.TOPIC_NAME_INVALID, null) }
        } else {
            verify(exactly = 0) { endpoint.publishAcknowledge(any(), any(), any()) }
        }
        if (protocol == 5 && qos == 2) {
            verify(exactly = 1) { endpoint.publishReceived(7, MqttPubRecReasonCode.TOPIC_NAME_INVALID, null) }
        } else {
            verify(exactly = 0) { endpoint.publishReceived(any(), any(), any()) }
        }
        verify(exactly = if (protocol == 4 || qos == 0) 1 else 0) { endpoint.close() }
    }

    @Test
    fun `failed release commit never sends PUBCOMP and can be retried`() = runBlocking(vertx.dispatcher()) {
        processor.handlePublish(client, message("payload"))
        rejectReleases = true

        processor.handlePubRel(client, 7)
        verify(exactly = 0) { endpoint.publishComplete(any()) }
        rejectReleases = false
        processor.handlePubRel(client, 7)

        verify(exactly = 1) { endpoint.publishComplete(7) }
        coVerify(exactly = 0) { clientManager.acceptMessageLocally(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `PUBCOMP waits for the physical release commit`() = runBlocking(vertx.dispatcher()) {
        val entered = CompletableDeferred<Unit>()
        val allowCommit = CountDownLatch(1)
        every { owned.releaseInboundQos2(any(), any(), any()) } answers {
            entered.complete(Unit)
            check(allowCommit.await(5, TimeUnit.SECONDS))
            released
        }
        processor.handlePublish(client, message("payload"))
        val completing = async { processor.handlePubRel(client, 7) }
        try {
            withTimeout(5_000) { entered.await() }
            assertFalse(completing.isCompleted)
            verify(exactly = 0) { endpoint.publishComplete(any()) }
            allowCommit.countDown()
            withTimeout(5_000) { completing.await() }
            verify(exactly = 1) { endpoint.publishComplete(7) }
        } finally {
            allowCommit.countDown()
        }
    }

    @Test
    fun `lost PUBCOMP write retries the durable receipt without replaying application effects`() = runBlocking(vertx.dispatcher()) {
        var acknowledgements = 0
        every { endpoint.publishComplete(7) } answers {
            if (++acknowledgements == 1) error("PUBCOMP write failed")
            endpoint
        }
        processor.handlePublish(client, message("payload", retained = true))

        processor.handlePubRel(client, 7)
        processor.handlePubRel(client, 7)

        assertEquals(2, acknowledgements)
        verify(exactly = 2) { owned.releaseInboundQos2(receipt.sourceOwner, 7, null) }
        verify(exactly = 0) { storage.retainedMessageStorage.saveRetainedMessage(any(), any(), any()) }
        coVerify(exactly = 0) { clientManager.acceptMessageLocally(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `MQTT5 unknown PUBREL replies packet identifier not found and preserves outbound state`() = runBlocking(vertx.dispatcher()) {
        client.protocolVersion = 5
        every { owned.releaseInboundQos2(any(), any(), any()) } returns null
        val outbound = InflightMessage(7, message("outbound"), MqttQoS.EXACTLY_ONCE, "outbound",
            status = InflightStatus.WAITING_FOR_PUBREC)
        client.addInflightMessage(outbound)

        processor.handlePubRel(client, 7)

        verify(exactly = 1) { endpoint.publishComplete(7, MqttPubCompReasonCode.PACKET_IDENTIFIER_NOT_FOUND, null) }
        assertSame(outbound, client.getInflightMessage(7))
    }

    @Test
    fun `MQTT 311 unknown PUBREL settles the handshake without creating a publication`() = runBlocking(vertx.dispatcher()) {
        every { owned.releaseInboundQos2(any(), any(), any()) } returns null

        processor.handlePubRel(client, 7)

        verify(exactly = 1) { endpoint.publishComplete(7) }
        verify(exactly = 0) { owned.receiveInboundQos2(any(), any(), any(), any(), any()) }
    }

    @Test
    fun `runtime session clear does not erase a resumable receipt`() = runBlocking(vertx.dispatcher()) {
        processor.handlePublish(client, message("payload"))
        client.clearSession()

        processor.handlePubRel(client, 7)

        verify(exactly = 1) { owned.releaseInboundQos2(receipt.sourceOwner, 7, null) }
        verify(exactly = 1) { endpoint.publishComplete(7) }
        assertTrue(client.getInflightMessages().isEmpty())
    }

    @Test
    fun `legacy handler positions retain QoS0 and QoS1 ordering`() = runBlocking(vertx.dispatcher()) {
        val calls = mutableListOf<String>()
        registerCounter(HandlerPosition.FIRST, "first", calls)
        registerCounter(HandlerPosition.BEFORE_LAST, "before-last", calls)
        registerCounter(HandlerPosition.LAST, "last", calls)

        processor.handlePublish(client, message("qos0", qos = MqttQoS.AT_MOST_ONCE))
        processor.handlePublish(client, message("qos1", qos = MqttQoS.AT_LEAST_ONCE))

        assertEquals(listOf("first:0", "before-last:0", "last:0", "first:1", "before-last:1", "last:1"), calls)
    }

    @Test
    fun `QoS2 refuses legacy publish plugins before invoking any plugin or accepting a receipt`() = runBlocking(vertx.dispatcher()) {
        val calls = mutableListOf<String>()
        registerCounter(HandlerPosition.FIRST, "legacy", calls)

        processor.handlePublish(client, message("payload"))

        assertTrue(calls.isEmpty())
        verify(exactly = 0) { owned.receiveInboundQos2(any(), any(), any(), any(), any()) }
        verify(exactly = 0) { endpoint.publishReceived(7) }
        verify(exactly = 1) { endpoint.close() }
    }

    @Test
    fun `explicit admission freezes JSON metadata into the durable receipt request`() = runBlocking(vertx.dispatcher()) {
        Application.handlerRegistry.registerPublishAdmission(TenantAdmissionHandler(), HandlerPosition.FIRST)

        processor.handlePublish(client, message("tenant-a"))

        verify(exactly = 1) { owned.receiveInboundQos2(receipt.sourceOwner, 7, any(), match {
            it.metadata().getString("tenant") == "tenant-a"
        }, any()) }
        verify(exactly = 1) { endpoint.publishReceived(7) }
    }

    @Test
    fun `admission refusal after next returns cannot commit a receipt or send successful PUBREC`() = runBlocking(vertx.dispatcher()) {
        Application.handlerRegistry.registerPublishAdmission(RefuseAfterNextAdmission(), HandlerPosition.FIRST)

        processor.handlePublish(client, message("payload"))

        verify(exactly = 0) { owned.receiveInboundQos2(any(), any(), any(), any(), any()) }
        verify(exactly = 0) { endpoint.publishReceived(7) }
        verify(exactly = 1) { endpoint.close() }
    }

    @Test
    fun `metadata added after admission next returns is frozen before successful PUBREC`() = runBlocking(vertx.dispatcher()) {
        Application.handlerRegistry.registerPublishAdmission(MetadataAfterNextAdmission(), HandlerPosition.FIRST)

        processor.handlePublish(client, message("payload"))

        verify(exactly = 1) { owned.receiveInboundQos2(receipt.sourceOwner, 7, any(), match {
            it.metadata().getString("tenant") == "after-next"
        }, any()) }
        verify(exactly = 1) { endpoint.publishReceived(7) }
    }

    private class MetadataAfterNextAdmission : StepHandler<MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            next()
            context.setPublicationMetadata(JsonObject().put("tenant", "after-next"))
        }
    }

    private class RefuseAfterNextAdmission : StepHandler<MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            next()
            context.terminate()
        }
    }

    private fun registerCounter(position: HandlerPosition, label: String, calls: MutableList<String>) {
        Application.handlerRegistry.register(MessageType.PUBLISH, CounterHandler(label, calls), position)
    }

    private class CounterHandler(private val label: String, private val calls: MutableList<String>) : StepHandler<MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            calls += "$label:${context.message.qosLevel().value()}"
            next()
        }
    }

    private class TenantAdmissionHandler : StepHandler<MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            context.setPublicationMetadata(JsonObject().put("tenant", context.message.payload().toString()))
            next()
        }
    }

    private fun message(payload: String, duplicate: Boolean = false, retained: Boolean = false,
        qos: MqttQoS = MqttQoS.EXACTLY_ONCE): MqttPublishMessage =
        MqttPublishMessage.create(7, qos, duplicate, retained, "test/topic", Buffer.buffer(payload), MqttProperties())
}
