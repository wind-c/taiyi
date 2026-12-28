package com.wind.taiyi.chain

import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.runBlocking
import kotlin.coroutines.cancellation.CancellationException
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class HandlerChainTest {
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
  fun `test execute chain with default handlers`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val handler1 = TestHandler("handler1", executionOrder)
    val handler2 = TestHandler("handler2", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(handler1, handler2),
      handlerRegistry = handlerRegistry
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("handler1", "handler2"), executionOrder)
    assertFalse(context.isTerminated())
  }

  @Test
  fun `test execute chain with registered handlers at FIRST position`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val defaultHandler = TestHandler("default", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(defaultHandler),
      handlerRegistry = handlerRegistry
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("first", executionOrder),
      HandlerPosition.FIRST
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("first", "default"), executionOrder)
  }

  @Test
  fun `test execute chain with registered handlers at LAST position`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val defaultHandler = TestHandler("default", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(defaultHandler),
      handlerRegistry = handlerRegistry
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("last", executionOrder),
      HandlerPosition.LAST
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("default", "last"), executionOrder)
  }

  @Test
  fun `test execute chain with BEFORE_AUTH position`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val authHandler = TestAuthHandler("auth", executionOrder)
    val defaultHandler = TestHandler("default", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(authHandler, defaultHandler),
      handlerRegistry = handlerRegistry
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("before-auth", executionOrder),
      HandlerPosition.BEFORE_AUTH
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("before-auth", "auth", "default"), executionOrder)
  }

  @Test
  fun `test execute chain with AFTER_AUTH position`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val authHandler = TestAuthHandler("auth", executionOrder)
    val defaultHandler = TestHandler("default", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(authHandler, defaultHandler),
      handlerRegistry = handlerRegistry
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("after-auth", executionOrder),
      HandlerPosition.AFTER_AUTH
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("auth", "after-auth", "default"), executionOrder)
  }

  @Test
  fun `test execute chain with REPLACE_AUTH position`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val authHandler = TestAuthHandler("original-auth", executionOrder)
    val defaultHandler = TestHandler("default", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(authHandler, defaultHandler),
      handlerRegistry = handlerRegistry
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestAuthHandler("replaced-auth", executionOrder),
      HandlerPosition.REPLACE_AUTH
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("replaced-auth", "default"), executionOrder)
    assertFalse(executionOrder.contains("original-auth"))
  }

  @Test
  fun `test execute chain with multiple handlers at same position respects priority`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val defaultHandler = TestHandler("default", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(defaultHandler),
      handlerRegistry = handlerRegistry
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("first-low", executionOrder),
      HandlerPosition.FIRST,
      priority = 10
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("first-high", executionOrder),
      HandlerPosition.FIRST,
      priority = 100
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("first-high", "first-low", "default"), executionOrder)
  }

  @Test
  fun `test chain termination stops execution`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val handler1 = TestHandler("handler1", executionOrder)
    val terminatingHandler = TerminatingHandler("terminating", executionOrder)
    val handler3 = TestHandler("handler3", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(handler1, terminatingHandler, handler3),
      handlerRegistry = handlerRegistry
    )

    val context = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context)

    assertEquals(listOf("handler1", "terminating"), executionOrder)
    assertTrue(context.isTerminated())
  }

  @Test
  fun `handler cancellation propagates instead of becoming a terminated publication`() {
    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(CancellingHandler()),
      handlerRegistry = handlerRegistry
    )
    val context: ChainContext<MqttPublishMessage> = ChainContext(null, MockMqttPublishMessage())

    assertThrows(CancellationException::class.java) {
      runBlocking { chain.execute(context) }
    }
    assertFalse(context.isTerminated())
  }

  @Test
  fun `test cache mechanism - handlers rebuilt only when version changes`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val defaultHandler = TestHandler("default", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(defaultHandler),
      handlerRegistry = handlerRegistry
    )

    val context1 = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context1)
    assertEquals(listOf("default"), executionOrder)

    // 第二次执行,应该使用缓存
    executionOrder.clear()
    val context2 = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context2)
    assertEquals(listOf("default"), executionOrder)

    // 注册新处理器,版本号变化
    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("registered", executionOrder),
      HandlerPosition.LAST
    )

    // 第三次执行,应该重建并包含新处理器
    executionOrder.clear()
    val context3 = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context3)
    assertEquals(listOf("default", "registered"), executionOrder)
  }

  @Test
  fun `test unregister handler triggers rebuild`() = runBlocking {
    val executionOrder = mutableListOf<String>()

    val defaultHandler = TestHandler("default", executionOrder)
    val registeredHandler = TestHandler("registered", executionOrder)

    val chain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(defaultHandler),
      handlerRegistry = handlerRegistry
    )

    handlerRegistry.register(
      MessageType.PUBLISH,
      registeredHandler,
      HandlerPosition.LAST
    )

    val context1 = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context1)
    assertEquals(listOf("default", "registered"), executionOrder)

    // 注销处理器
    handlerRegistry.unregister(MessageType.PUBLISH, registeredHandler)

    executionOrder.clear()
    val context2 = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    chain.execute(context2)
    assertEquals(listOf("default"), executionOrder)
  }

  @Test
  fun `test different message types have independent handler lists`() = runBlocking {
    val publishOrder = mutableListOf<String>()
    val subscribeOrder = mutableListOf<String>()

    val publishChain = HandlerChain(
      messageType = MessageType.PUBLISH,
      defaultHandlers = mutableListOf(TestHandler("publish-default", publishOrder)),
      handlerRegistry = handlerRegistry
    )

    val subscribeChain = HandlerChain(
      messageType = MessageType.SUBSCRIBE,
      defaultHandlers = mutableListOf(TestHandler("subscribe-default", subscribeOrder)),
      handlerRegistry = handlerRegistry
    )

    // 只为 PUBLISH 注册处理器
    handlerRegistry.register(
      MessageType.PUBLISH,
      TestHandler("publish-registered", publishOrder),
      HandlerPosition.LAST
    )

    val publishContext = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    val subscribeContext = ChainContext(
      client = null,
      message = MockMqttPublishMessage() as MqttPublishMessage
    )

    publishChain.execute(publishContext)
    subscribeChain.execute(subscribeContext)

    assertEquals(listOf("publish-default", "publish-registered"), publishOrder)
    assertEquals(listOf("subscribe-default"), subscribeOrder)
  }

  // 测试用的处理器类
  private class CancellingHandler : StepHandler<MqttPublishMessage>() {
    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
      throw CancellationException("handler cancelled")
    }
  }

  private class TestHandler(
    private val name: String,
    private val executionOrder: MutableList<String>
  ) : StepHandler<MqttPublishMessage>() {
    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
      executionOrder.add(name)
      next()
    }
  }

  private class TestAuthHandler(
    private val name: String,
    private val executionOrder: MutableList<String>
  ) : StepHandler<MqttPublishMessage>(), AuthHandler {
    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
      executionOrder.add(name)
      next()
    }
  }

  private class TerminatingHandler(
    private val name: String,
    private val executionOrder: MutableList<String>
  ) : StepHandler<MqttPublishMessage>() {
    override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
      executionOrder.add(name)
      context.terminate()
      // 不调用 next()
    }
  }

  private class MockMqttPublishMessage : MqttPublishMessage {
    override fun messageId(): Int = 1
    override fun qosLevel(): io.netty.handler.codec.mqtt.MqttQoS =
      io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE
    override fun isDup(): Boolean = false
    override fun isRetain(): Boolean = false
    override fun topicName(): String = "test/topic"
    override fun payload(): io.vertx.core.buffer.Buffer =
      io.vertx.core.buffer.Buffer.buffer("test")

    override fun ack() {
      TODO("Not yet implemented")
    }

    override fun properties(): io.netty.handler.codec.mqtt.MqttProperties =
      io.netty.handler.codec.mqtt.MqttProperties()
  }
}
