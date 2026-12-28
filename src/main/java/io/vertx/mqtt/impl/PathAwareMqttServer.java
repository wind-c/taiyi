/*
 * Copyright 2016 Red Hat Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.vertx.mqtt.impl;

import com.wind.taiyi.common.MqttInboundFlowControl;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.MessageToMessageDecoder;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.ContinuationWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolConfig;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketServerExtensionHandler;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketServerExtensionHandshaker;
import io.netty.handler.codec.http.websocketx.extensions.compression.DeflateFrameServerExtensionHandshaker;
import io.netty.handler.codec.http.websocketx.extensions.compression.PerMessageDeflateServerExtensionHandshaker;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttDecoder;
import io.netty.handler.codec.mqtt.MqttEncoder;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.ReferenceCountUtil;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.internal.VertxInternal;
import io.vertx.core.internal.net.NetSocketInternal;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.ServerSSLOptions;
import io.vertx.mqtt.MqttEndpoint;
import io.vertx.mqtt.MqttServer;
import io.vertx.mqtt.MqttServerOptions;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

import static io.vertx.mqtt.MqttServerOptions.MQTT_SUBPROTOCOL_CSV_LIST;

/**
 * Transport demand and WebSocket path adapter for vertx-mqtt 5.2.1.
 *
 * Adapted from io.vertx.mqtt.impl.MqttServerImpl in the Apache-2.0 source JAR:
 * https://repo.maven.apache.org/maven2/io/vertx/vertx-mqtt/5.2.1/vertx-mqtt-5.2.1-sources.jar
 * Taiyi changes: endpoint transport demand, raw MQTT property validation, Topic Alias handling,
 * continuation frames and immutable per-instance path/options, with the same path in the
 * HTTP gate and upgrade handler. Reuses the MQTT connection engine
 * and frame codecs; this same-package bridge requires the same classloader.
 * Review against upstream internals when upgrading Vert.x; module-path use is unsupported.
 */
public final class PathAwareMqttServer implements MqttServer {

  private final String webSocketPath;
  private final int maxTopicAlias;

  private final VertxInternal vertx;
  private final NetServer server;
  private Handler<MqttEndpoint> endpointHandler;
  private BiConsumer<MqttEndpoint, MqttInboundFlowControl> inboundEndpointHandler;
  private Handler<Throwable> exceptionHandler;

  private final MqttServerOptions options;

  public PathAwareMqttServer(Vertx vertx, MqttServerOptions options, String webSocketPath) {
    this(vertx, options, webSocketPath, 0);
  }

  public PathAwareMqttServer(Vertx vertx, MqttServerOptions options, String webSocketPath, int maxTopicAlias) {
    if (maxTopicAlias < 0 || maxTopicAlias > 0xFFFF) {
      throw new IllegalArgumentException("Topic Alias Maximum must fit in an unsigned two-byte integer");
    }
    this.vertx = (VertxInternal) vertx;
    this.options = new MqttServerOptions(options);
    this.webSocketPath = webSocketPath;
    this.maxTopicAlias = maxTopicAlias;
    this.server = vertx.createNetServer(this.options);
  }

  @Override
  public Future<MqttServer> listen() {
    return listen(this.options.getPort());
  }

  @Override
  public Future<MqttServer> listen(int port, String host) {
    Handler<MqttEndpoint> h1 = endpointHandler;
    BiConsumer<MqttEndpoint, MqttInboundFlowControl> inboundHandler = inboundEndpointHandler;
    Handler<Throwable> h2 = exceptionHandler;
    if (h1 == null && inboundHandler == null) {
      return vertx.getOrCreateContext().failedFuture(new IllegalStateException("Please set handler before server is listening"));
    }
    server.connectHandler(so -> {
      NetSocketInternal soi = (NetSocketInternal) so;
      ChannelPipeline pipeline = soi.channelHandlerContext().pipeline();

      MqttOutboundPacketLimit outboundLimit = new MqttOutboundPacketLimit();
      initChannel(pipeline, outboundLimit);
      MqttPublishTopicAlias topicAliases = new MqttPublishTopicAlias(maxTopicAlias);
      MqttServerConnection conn = new MqttServerConnection(soi,
        endpoint -> {
          topicAliases.setEndpoint(endpoint);
          if (inboundHandler != null) {
            inboundHandler.accept(endpoint, new MqttInboundFlowControl(soi, outboundLimit.clientIdentifierAssigned()));
          } else {
            h1.handle(endpoint);
          }
        }, h2, options);

      soi.eventHandler(evt -> {
        if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete) {
          synchronized (conn) {
            conn.handleHandshakeComplete((WebSocketServerProtocolHandler.HandshakeComplete) evt);
          }
        }
        ReferenceCountUtil.release(evt);
      });

      soi.messageHandler(msg -> {
        synchronized (conn) {
          if (msg instanceof MqttPropertyGuard.PacketRejection rejection) {
            if (!topicAliases.rejectInvalidPacket(rejection)) soi.close();
          } else {
            if (msg instanceof MqttConnectMessage connect && connect.decoderResult().isSuccess()) {
              outboundLimit.readConnect(connect);
            }
            topicAliases.handleMessage(conn, msg);
          }
        }
      });
    });
    return server.listen(port, host).map(this);
  }

  @Override
  public Future<MqttServer> listen(int port) {
    return listen(port, this.options.getHost());
  }

  @Override
  public synchronized MqttServer endpointHandler(Handler<MqttEndpoint> handler) {
    endpointHandler = handler;
    inboundEndpointHandler = null;
    return this;
  }

  public synchronized PathAwareMqttServer inboundEndpointHandler(BiConsumer<MqttEndpoint, MqttInboundFlowControl> handler) {
    inboundEndpointHandler = handler;
    endpointHandler = null;
    return this;
  }

  @Override
  public synchronized MqttServer exceptionHandler(Handler<Throwable> handler) {
    exceptionHandler = handler;
    return this;
  }

  @Override
  public Future<Boolean> updateSSLOptions(ServerSSLOptions options, boolean force) {
    return server.updateSSLOptions(options, force);
  }

  @Override
  public int actualPort() {
    return server.actualPort();
  }

  @Override
  public Future<Void> close() {
    return server.close();
  }

  private static class WebSocketPathHandler extends ChannelInboundHandlerAdapter {
    private final String webSocketPath;

    WebSocketPathHandler(String webSocketPath) {
      this.webSocketPath = webSocketPath;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
      if (msg instanceof FullHttpRequest) {
        FullHttpRequest request = (FullHttpRequest) msg;
        if (!isWebSocketPath(request.uri())) {
          FullHttpResponse response = new DefaultFullHttpResponse(
            request.protocolVersion(), HttpResponseStatus.NOT_FOUND);
          HttpUtil.setContentLength(response, 0);
          ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
          ReferenceCountUtil.release(request);
          return;
        }
        ctx.pipeline().remove(this);
      }
      ctx.fireChannelRead(msg);
    }

    private boolean isWebSocketPath(String uri) {
      return webSocketPath.equals(uri) || uri.startsWith(webSocketPath + "?");
    }
  }

  private void initChannel(ChannelPipeline pipeline, MqttOutboundPacketLimit outboundLimit) {

    pipeline.addBefore("handler", "mqttEncoder", MqttEncoder.INSTANCE);
    pipeline.addBefore("handler", "mqttDecoder", new MqttDecoder(this.options.getMaxMessageSize(), this.options.getMaxClientIdLength()));
    pipeline.addBefore("mqttDecoder", "mqttProperties", new MqttPropertyGuard(this.options.getMaxMessageSize()));
    // adding the idle state handler for timeout on CONNECT packet
    pipeline.addBefore("handler", "idle", new IdleStateHandler(this.options.timeoutOnConnect(), 0, 0));
    pipeline.addBefore("handler", "timeoutOnConnect", new ChannelDuplexHandler() {

      @Override
      public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {

        if (evt instanceof IdleStateEvent) {
          IdleStateEvent e = (IdleStateEvent) evt;
          if (e.state() == IdleState.READER_IDLE) {
            // as MQTT 3.1.1 describes, if no packet is sent after a "reasonable" time (here CONNECT timeout)
            // the connection is closed
            ctx.channel().close();
          }
        }

        super.userEventTriggered(ctx, evt);
      }
    });

    if (options.isUseWebSocket()) {
      int maxFrameSize = options.getWebSocketMaxFrameSize();

      pipeline.addBefore("mqttEncoder", "httpServerCodec", new HttpServerCodec());
      pipeline.addAfter("httpServerCodec", "aggregator", new HttpObjectAggregator(maxFrameSize));
      pipeline.addAfter("aggregator", "webSocketPathHandler", new WebSocketPathHandler(webSocketPath));

      List<WebSocketServerExtensionHandshaker> extensionHandshakers = createExtensionHandshakers();
      String webSocketHandlerBase = "webSocketPathHandler";

      if (!extensionHandshakers.isEmpty()) {
        WebSocketServerExtensionHandler extensionHandler = new WebSocketServerExtensionHandler(
          extensionHandshakers.toArray(new WebSocketServerExtensionHandshaker[0]));
        pipeline.addAfter(webSocketHandlerBase, "webSocketExtensionHandler", extensionHandler);
        webSocketHandlerBase = "webSocketExtensionHandler";
      }

      // The preceding exact-path gate excludes prefixes; Netty also needs query support.
      pipeline.addAfter(webSocketHandlerBase, "webSocketHandler",
        new WebSocketServerProtocolHandler(WebSocketServerProtocolConfig.newBuilder()
          .websocketPath(webSocketPath)
          .subprotocols(MQTT_SUBPROTOCOL_CSV_LIST)
          .checkStartsWith(true)
          .handshakeTimeoutMillis(10000L)
          .maxFramePayloadLength(maxFrameSize)
          .allowMaskMismatch(false)
          .allowExtensions(!extensionHandshakers.isEmpty())
          .dropPongFrames(true)
          .build()));

      pipeline.addAfter("webSocketHandler", "bytebuf2wsEncoder", new MqttServerImpl.ByteBufToWebSocketFrameEncoder());
      pipeline.addAfter("bytebuf2wsEncoder", "ws2bytebufDecoder", new MessageToMessageDecoder<WebSocketFrame>() {
        @Override
        public boolean acceptInboundMessage(Object message) {
          return message instanceof BinaryWebSocketFrame || message instanceof ContinuationWebSocketFrame;
        }

        @Override
        protected void decode(ChannelHandlerContext ctx, WebSocketFrame frame, List<Object> out) {
          out.add(frame.content().retain());
        }
      });
    }
    // Outbound handlers run in reverse order. Inspect MQTT bytes before WebSocket framing.
    pipeline.addBefore("mqttEncoder", "mqttOutboundPacketLimit", outboundLimit);
  }

  private List<WebSocketServerExtensionHandshaker> createExtensionHandshakers() {
    ArrayList<WebSocketServerExtensionHandshaker> extensionHandshakers = new ArrayList<>();

    if (options.isPerFrameWebSocketCompressionSupported()) {
      extensionHandshakers.add(new DeflateFrameServerExtensionHandshaker(options.getWebSocketCompressionLevel()));
    }
    if (options.isPerMessageWebSocketCompressionSupported()) {
      extensionHandshakers.add(new PerMessageDeflateServerExtensionHandshaker(options.getWebSocketCompressionLevel(),
        ZlibCodecFactory.isSupportingWindowSizeAndMemLevel(), PerMessageDeflateServerExtensionHandshaker.MAX_WINDOW_SIZE,
        options.isWebSocketAllowServerNoContext(), options.isWebSocketPreferredClientNoContext()));
    }
    return extensionHandshakers;
  }
}
