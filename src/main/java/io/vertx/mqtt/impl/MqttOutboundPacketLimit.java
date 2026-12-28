package io.vertx.mqtt.impl;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.EncoderException;
import io.netty.handler.codec.mqtt.MqttConnectMessage;
import io.netty.handler.codec.mqtt.MqttProperties;

import java.util.ArrayList;
import java.util.List;

/** Applies the peer's MQTT 5 limit to encoded packets before transport framing. */
final class MqttOutboundPacketLimit extends ChannelOutboundHandlerAdapter {
  private boolean connectSeen;
  private boolean clientIdentifierAssigned;
  private volatile long maximum = Long.MAX_VALUE;

  void readConnect(MqttConnectMessage connect) {
    if (connectSeen) return;
    connectSeen = true;
    if (connect.variableHeader().version() != 5) return;
    clientIdentifierAssigned = connect.payload().clientIdentifier().isEmpty();
    MqttProperties.MqttProperty<?> property =
      connect.variableHeader().properties().getProperty(MqttProperties.MAXIMUM_PACKET_SIZE);
    if (property != null) maximum = Integer.toUnsignedLong((Integer) property.value());
  }

  boolean clientIdentifierAssigned() {
    return clientIdentifierAssigned;
  }

  @Override
  public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
    if (!(message instanceof ByteBuf packet) || packet.readableBytes() <= maximum) {
      ctx.write(message, promise);
      return;
    }
    int length = packet.readableBytes();
    ByteBuf smaller;
    try {
      smaller = compactResponse(ctx, packet);
    } catch (RuntimeException failure) {
      failWrite(ctx, promise, failure);
      return;
    } finally {
      packet.release();
    }
    if (smaller != null) {
      ctx.write(smaller, promise);
    } else {
      failWrite(ctx, promise, new EncoderException("MQTT packet of " + length + " bytes exceeds peer maximum " + maximum));
    }
  }

  private static void failWrite(ChannelHandlerContext ctx, ChannelPromise promise, Throwable failure) {
    promise.tryFailure(failure);
    ctx.close();
  }

  private ByteBuf compactResponse(ChannelHandlerContext ctx, ByteBuf packet) {
    int header = packet.getUnsignedByte(packet.readerIndex());
    if (header != 0x90 && header != 0xE0) return null;
    ByteBuf body = packet.duplicate();
    body.skipBytes(1);
    int remaining = readVariableInteger(body);
    if (remaining != body.readableBytes()) throw new EncoderException("Invalid encoded MQTT packet length");
    return header == 0x90 ? compactSubAck(ctx, body) : compactDisconnect(ctx, body);
  }

  private ByteBuf compactSubAck(ChannelHandlerContext ctx, ByteBuf body) {
    int packetId = body.readUnsignedShort();
    // Both SUBACK properties are optional diagnostics.
    body.skipBytes(readVariableInteger(body));
    int remaining = 3 + body.readableBytes();
    ByteBuf packet = allocatePacket(ctx, 0x90, remaining);
    if (packet != null) {
      packet.writeShort(packetId);
      packet.writeByte(0); // Property Length
      packet.writeBytes(body);
    }
    return packet;
  }

  private ByteBuf compactDisconnect(ChannelHandlerContext ctx, ByteBuf body) {
    if (!body.isReadable()) return null;
    int reason = body.readUnsignedByte();
    List<ByteBuf> kept = new ArrayList<>(2);
    int keptLength = 0;
    if (body.isReadable()) {
      ByteBuf properties = body.readSlice(readVariableInteger(body));
      if (body.isReadable()) throw new EncoderException("Unexpected DISCONNECT payload");
      while (properties.isReadable()) {
        int start = properties.readerIndex();
        int id = readVariableInteger(properties);
        switch (id) {
          case MqttProperties.REASON_STRING -> skipString(properties);
          case MqttProperties.USER_PROPERTY -> {
            skipString(properties);
            skipString(properties);
          }
          case MqttProperties.SESSION_EXPIRY_INTERVAL, MqttProperties.SERVER_REFERENCE -> {
            if (id == MqttProperties.SESSION_EXPIRY_INTERVAL) properties.skipBytes(4);
            else skipString(properties);
            int length = properties.readerIndex() - start;
            kept.add(properties.slice(start, length));
            keptLength += length;
          }
          default -> throw new EncoderException("Invalid encoded DISCONNECT property " + id);
        }
      }
    }
    boolean includeReason = reason != 0 || keptLength > 0;
    int remaining = includeReason ? 1 : 0;
    if (keptLength > 0) remaining += variableIntegerBytes(keptLength) + keptLength;
    ByteBuf packet = allocatePacket(ctx, 0xE0, remaining);
    if (packet != null) {
      if (includeReason) packet.writeByte(reason);
      if (keptLength > 0) {
        writeVariableInteger(packet, keptLength);
        for (ByteBuf property : kept) packet.writeBytes(property);
      }
    }
    return packet;
  }

  private ByteBuf allocatePacket(ChannelHandlerContext ctx, int header, int remaining) {
    long size = 1L + variableIntegerBytes(remaining) + remaining;
    if (size > maximum) return null;
    ByteBuf packet = ctx.alloc().buffer((int) size);
    packet.writeByte(header);
    writeVariableInteger(packet, remaining);
    return packet;
  }

  private static void skipString(ByteBuf input) {
    input.skipBytes(input.readUnsignedShort());
  }

  private static int readVariableInteger(ByteBuf input) {
    int value = 0;
    for (int shift = 0; shift < 28; shift += 7) {
      int digit = input.readUnsignedByte();
      value |= (digit & 0x7F) << shift;
      if ((digit & 0x80) == 0) return value;
    }
    throw new EncoderException("Invalid variable byte integer in encoded MQTT packet");
  }

  private static int variableIntegerBytes(int value) {
    if (value < 128) return 1;
    if (value < 16_384) return 2;
    if (value < 2_097_152) return 3;
    return 4;
  }

  private static void writeVariableInteger(ByteBuf output, int value) {
    while (value >= 128) {
      output.writeByte((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    output.writeByte(value);
  }
}
