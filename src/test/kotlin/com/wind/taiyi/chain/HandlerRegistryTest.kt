package com.wind.taiyi.chain

import com.wind.taiyi.Application
import io.vertx.mqtt.messages.MqttPublishMessage
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class HandlerRegistryTest {
  val handlerRegistry = HandlerRegistry()

  @BeforeEach
  fun setUp() {
    handlerRegistry.clearAll()
  }

  @AfterEach
  fun tearDown() {
    handlerRegistry.clearAll()
  }

  @Test
  fun `test register handler increases version`() {
    val initialVersion = handlerRegistry.getVersion(MessageType.PUBLISH)

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestPublishHandler(),
      HandlerPosition.FIRST
    )

    val newVersion = handlerRegistry.getVersion(MessageType.PUBLISH)
    assertTrue(newVersion > initialVersion)
  }

  @Test
  fun `test register multiple handlers`() {
    handlerRegistry.register(MessageType.PUBLISH, TestPublishHandler(), HandlerPosition.FIRST)
    handlerRegistry.register(MessageType.PUBLISH, TestPublishHandler(), HandlerPosition.LAST)

    val handlers = handlerRegistry.getRegisteredHandlers<MqttPublishMessage>(MessageType.PUBLISH)
    assertEquals(2, handlers.size)
  }

  @Test
  fun `test unregister handler increases version`() {
    val handler = TestPublishHandler()
    handlerRegistry.register(MessageType.PUBLISH, handler, HandlerPosition.FIRST)

    val versionBeforeUnregister = handlerRegistry.getVersion(MessageType.PUBLISH)
    handlerRegistry.unregister(MessageType.PUBLISH, handler)

    val versionAfterUnregister = handlerRegistry.getVersion(MessageType.PUBLISH)
    assertTrue(versionAfterUnregister > versionBeforeUnregister)
  }

  @Test
  fun `test unregister removes handler`() {
    val handler = TestPublishHandler()
    handlerRegistry.register(MessageType.PUBLISH, handler, HandlerPosition.FIRST)

    assertEquals(1, handlerRegistry.getRegisteredHandlers<MqttPublishMessage>(MessageType.PUBLISH).size)

    handlerRegistry.unregister(MessageType.PUBLISH, handler)

    assertEquals(0, handlerRegistry.getRegisteredHandlers<MqttPublishMessage>(MessageType.PUBLISH).size)
  }

  private class TestPublishHandler : StepHandler<MqttPublishMessage>() {
    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
      next()
    }
  }
}
