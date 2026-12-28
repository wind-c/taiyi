package com.wind.taiyi.common

import io.netty.channel.ChannelHandlerContext
import io.netty.channel.ChannelInboundHandlerAdapter
import io.netty.handler.timeout.IdleState
import io.netty.handler.timeout.IdleStateEvent
import io.netty.handler.timeout.IdleStateHandler
import io.netty.util.ReferenceCountUtil
import io.vertx.core.internal.net.NetSocketInternal
import java.util.concurrent.atomic.AtomicBoolean

/** Connection-local read demand; all transport mutations run on the socket event loop. */
class MqttInboundFlowControl(
    private val socket: NetSocketInternal,
    val clientIdentifierAssigned: Boolean
) {
    private val channel = socket.channelHandlerContext().channel()
    private val sealed = AtomicBoolean(false)
    private var paused = false

    init {
        val pipeline = channel.pipeline()
        // The upstream connection installs these handlers before delivering CONNECT.
        val nextHandler = if (pipeline.get("keepAliveHandler") != null) "keepAliveHandler" else "handler"
        pipeline.addBefore(nextHandler, "taiyiInboundFlowControl", object : ChannelInboundHandlerAdapter() {
            override fun userEventTriggered(ctx: ChannelHandlerContext, event: Any) {
                // An intentional broker pause does not indicate an idle peer.
                if (paused && event is IdleStateEvent && event.state() == IdleState.READER_IDLE) return
                ctx.fireUserEventTriggered(event)
            }
        })
    }

    fun pauseReading() = onEventLoop {
        if (!sealed.get() && !paused) {
            paused = true
            socket.pause()
        }
    }

    fun resumeReading() = onEventLoop {
        if (!sealed.get() && paused) {
            channel.pipeline().get(IdleStateHandler::class.java)?.resetReadTimeout()
            paused = false
            socket.resume()
        }
    }

    fun sealReading() {
        if (!sealed.compareAndSet(false, true)) return
        onEventLoop {
            // Vert.x retains paused packets, including a heap-backed tail after close.
            // Drain them into a release sink; no closed actor receives late callbacks.
            socket.messageHandler { message -> ReferenceCountUtil.release(message) }
            paused = false
            socket.resume()
        }
    }

    private fun onEventLoop(action: () -> Unit) {
        if (channel.eventLoop().inEventLoop()) action() else channel.eventLoop().execute(action)
    }
}
