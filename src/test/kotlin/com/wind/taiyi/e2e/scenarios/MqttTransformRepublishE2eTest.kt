package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.MqttPublishHelper
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import com.wind.taiyi.e2e.RuleEngineSetupHelper
import com.wind.taiyi.verticles.ruleengine.ActionFactory
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.MqttSubAckMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/** MQTT 发布触发 SQL 规则后，订阅端收到 MessageTransform 重新发布的消息。 */
@Tag("e2e")
class MqttTransformRepublishE2eTest : RuleEngineE2eTestBase() {

    private val connectorId = "e2e-transform-connector"
    private val actionId = "e2e-transform-action"
    private val ruleId = "e2e-transform-rule"
    private val sourceTopic = "device/raw"
    private val targetTopic = "transformed/data"

    @BeforeEach
    fun setup() = runBlocking {
        val eventBus = getVertx().eventBus()
        // ActionFactory requires a registered connector. MessageTransformAction does not send through it.
        val connector = RuleEngineSetupHelper.createHttpConnector(eventBus, connectorId, "http://127.0.0.1:1/unused")
        assertTrue(connector.getBoolean("success", false), "The transform connector fixture must be saved")
        val action = RuleEngineSetupHelper.createTransformAction(
            eventBus, actionId, "E2E Transform Action", connectorId, target = targetTopic
        )
        assertTrue(action.getBoolean("success", false), "The transform action must be saved")
        val rule = RuleEngineSetupHelper.createSqlRule(
            eventBus, ruleId, "E2E Transform Rule",
            "SELECT * FROM \"$sourceTopic\"", listOf(actionId), sourceTopic
        )
        assertTrue(rule.getBoolean("success", false), "The transform SQL rule must be saved")
        withTimeout(E2eTestConfig.TEST_TIMEOUT_MS) {
            while (RuleFactory.get(ruleId) == null || ActionFactory.get(actionId) == null) {
                delay(E2eTestConfig.POLL_INTERVAL_MS)
            }
        }
    }

    @AfterEach
    fun cleanup() = runBlocking {
        RuleEngineSetupHelper.cleanupPipeline(getVertx().eventBus(), ruleId, actionId, connectorId)
    }

    @Test
    fun `mqtt message should be transformed and delivered to the target subscriber`(): Unit = runBlocking {
        val vertx = getVertx()
        val subscriber = MqttPublishHelper.connect(vertx, "e2e-transform-subscriber")
        val received = CompletableDeferred<MqttPublishMessage>()
        val subAck = CompletableDeferred<MqttSubAckMessage>()
        try {
            subscriber.publishHandler { received.complete(it) }
            subscriber.subscribeCompletionHandler { subAck.complete(it) }
            val subscriptionId = subscriber.subscribe(targetTopic, 1).coAwait()
            val acknowledgement = withTimeout(5_000) { subAck.await() }
            assertEquals(subscriptionId, acknowledgement.messageId())
            assertEquals(listOf(1), acknowledgement.grantedQoSLevels())

            val publisherId = "e2e-transform-client"
            val sourcePayload = """{"temp":30,"unit":"C"}"""
            val publisher = MqttPublishHelper.connect(vertx, publisherId)
            try {
                MqttPublishHelper.publish(publisher, sourceTopic, sourcePayload)
                val transformed = assertNotNull(
                    withTimeoutOrNull(E2eTestConfig.TEST_TIMEOUT_MS) { received.await() },
                    "The MQTT subscriber must receive the transformed message on $targetTopic"
                )
                assertEquals(targetTopic, transformed.topicName())
                assertEquals(MqttQoS.AT_LEAST_ONCE, transformed.qosLevel())
                val payload = transformed.payload().toJsonObject()
                assertEquals(publisherId, payload.getString("clientid"))
                assertEquals(sourceTopic, payload.getString("topic"))
                assertEquals(JsonObject(sourcePayload), JsonObject(payload.getString("payload")))
            } finally {
                MqttPublishHelper.disconnect(publisher)
            }
        } finally {
            MqttPublishHelper.disconnect(subscriber)
        }
    }
}
