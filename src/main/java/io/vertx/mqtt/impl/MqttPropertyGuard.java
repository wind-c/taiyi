package io.vertx.mqtt.impl;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.CorruptedFrameException;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.mqtt.MqttProperties;
import io.vertx.mqtt.messages.codes.MqttDisconnectReasonCode;

import java.nio.charset.StandardCharsets;
import java.util.List;

/** Checks inbound packet lengths and MQTT 5 properties before Netty decodes them. */
final class MqttPropertyGuard extends ByteToMessageDecoder {
  record PacketRejection(MqttDisconnectReasonCode reason, DecoderException failure) {}

  private final int maxMessageSize;
  private boolean firstPacket = true;
  private boolean mqtt5;
  private boolean rejected;
  private int bytesToForward;

  MqttPropertyGuard(int maxMessageSize) {
    this.maxMessageSize = maxMessageSize;
  }

  @Override
  protected void decode(ChannelHandlerContext ctx, ByteBuf input, List<Object> out) {
    if (rejected) {
      input.skipBytes(input.readableBytes());
      return;
    }
    if (bytesToForward > 0) {
      forwardAvailable(input, out, bytesToForward);
      return;
    }
    int start = input.readerIndex();
    int header = input.getUnsignedByte(start);
    if (firstPacket && header != 0x10) {
      ctx.pipeline().remove(this);
      return;
    }
    try {
      int remaining = 0;
      int fixedLength = 1;
      for (int digitIndex = 0; digitIndex < 4; digitIndex++) {
        if (input.readableBytes() <= fixedLength) return;
        int digit = input.getUnsignedByte(start + fixedLength++);
        remaining |= (digit & 0x7F) << (7 * digitIndex);
        if ((digit & 0x80) == 0) {
          boolean nonMinimalLength = digitIndex > 0 && digit == 0;
          if (mqtt5 && nonMinimalLength) {
            throw new CorruptedFrameException("Non-minimal MQTT Remaining Length");
          }
          if (remaining > maxMessageSize - fixedLength) {
            throw new TooLongFrameException("MQTT packet exceeds " + maxMessageSize + " bytes");
          }
          int frameLength = fixedLength + remaining;
          boolean publish = mqtt5 && (header >>> 4) == 3 && (header & 6) != 6;
          boolean subscribe = mqtt5 && header == 0x82;
          if (!firstPacket && !publish && !subscribe) {
            // Let Netty decode uninspected packets as their bytes arrive.
            forwardAvailable(input, out, frameLength);
            return;
          }
          if (input.readableBytes() < frameLength) return;
          ByteBuf body = input.slice(start + fixedLength, remaining);
          MqttDisconnectReasonCode propertyError = null;
          if (firstPacket) {
            mqtt5 = validateConnect(body);
            if (mqtt5 && nonMinimalLength) {
              throw new CorruptedFrameException("Non-minimal MQTT Remaining Length");
            }
            firstPacket = false;
          } else if (subscribe) {
            propertyError = subscribePropertyError(body);
          } else {
            propertyError = publishPropertyError(body, header);
          }
          if (propertyError != null) {
            rejectPacket(input, out, propertyError, null);
            return;
          }
          out.add(input.readRetainedSlice(frameLength));
          return;
        }
      }
      throw new CorruptedFrameException("MQTT Remaining Length exceeds four bytes");
    } catch (IndexOutOfBoundsException malformed) {
      reject(ctx, input, new CorruptedFrameException("Truncated CONNECT properties", malformed));
    } catch (DecoderException invalid) {
      if (firstPacket) reject(ctx, input, invalid);
      else rejectPacket(input, out, invalid instanceof TooLongFrameException
        ? MqttDisconnectReasonCode.PACKET_TOO_LARGE : MqttDisconnectReasonCode.MALFORMED_PACKET, invalid);
    }
  }

  private void rejectPacket(ByteBuf input, List<Object> out, MqttDisconnectReasonCode reason, DecoderException failure) {
    rejected = true;
    input.skipBytes(input.readableBytes());
    // Queue the error behind previously decoded packets, including a coalesced CONNECT.
    out.add(new PacketRejection(reason, failure));
  }

  private void forwardAvailable(ByteBuf input, List<Object> out, int length) {
    int available = Math.min(length, input.readableBytes());
    out.add(input.readRetainedSlice(available));
    bytesToForward = length - available;
  }

  private void reject(ChannelHandlerContext ctx, ByteBuf input, DecoderException failure) {
    rejected = true;
    input.skipBytes(input.readableBytes());
    ctx.close();
    ctx.fireExceptionCaught(failure);
  }

  private static boolean validateConnect(ByteBuf connect) {
    connect.skipBytes(connect.readUnsignedShort()); // Protocol name; Netty validates its content.
    if (connect.readUnsignedByte() != 5) return false;
    connect.skipBytes(3); // CONNECT flags and Keep Alive.
    int length = readVariableInteger(connect);
    ByteBuf properties = connect.readSlice(length);
    boolean seenReceiveMaximum = false;
    boolean seenMaximumPacketSize = false;
    while (properties.isReadable()) {
      int id = readVariableInteger(properties);
      if (id == MqttProperties.RECEIVE_MAXIMUM) {
        int value = properties.readUnsignedShort();
        if (seenReceiveMaximum || value == 0) {
          throw new CorruptedFrameException("CONNECT Receive Maximum must be nonzero and appear once");
        }
        seenReceiveMaximum = true;
      } else if (id == MqttProperties.MAXIMUM_PACKET_SIZE) {
        int value = properties.readInt();
        if (seenMaximumPacketSize || value == 0) {
          throw new CorruptedFrameException("CONNECT Maximum Packet Size must be nonzero and appear once");
        }
        seenMaximumPacketSize = true;
      } else {
        skipPropertyValue(properties, id);
      }
    }
    return true;
  }

  private static MqttDisconnectReasonCode publishPropertyError(ByteBuf publish, int header) {
    int qos = (header >>> 1) & 3;
    try {
      skipLengthPrefixed(publish); // Topic Name
      if (qos != 0) publish.skipBytes(2); // Packet Identifier
      ByteBuf properties = publish.readSlice(readCanonicalVariableInteger(publish));
      long seen = 0;
      boolean protocolError = false;
      while (properties.isReadable()) {
        int id = readCanonicalVariableInteger(properties);
        switch (id) {
          case MqttProperties.PAYLOAD_FORMAT_INDICATOR -> protocolError |= properties.readUnsignedByte() > 1;
          case MqttProperties.PUBLICATION_EXPIRY_INTERVAL -> properties.skipBytes(4);
          case MqttProperties.CONTENT_TYPE -> readUtf8String(properties);
          case MqttProperties.RESPONSE_TOPIC -> {
            ByteBuf topic = readUtf8String(properties);
            int length = topic.readableBytes();
            protocolError |= length == 0 || topic.indexOf(0, length, (byte) '+') >= 0
              || topic.indexOf(0, length, (byte) '#') >= 0;
          }
          case MqttProperties.CORRELATION_DATA -> skipLengthPrefixed(properties);
          case MqttProperties.TOPIC_ALIAS -> properties.skipBytes(2);
          case MqttProperties.SUBSCRIPTION_IDENTIFIER -> {
            // An identifier can travel with a delivery from broker to subscriber.
            readCanonicalVariableInteger(properties);
            protocolError = true;
            continue;
          }
          case MqttProperties.USER_PROPERTY -> {
            readUtf8String(properties);
            readUtf8String(properties);
            continue;
          }
          default -> {
            return MqttDisconnectReasonCode.MALFORMED_PACKET;
          }
        }
        long singleton = 1L << id;
        protocolError |= (seen & singleton) != 0;
        seen |= singleton;
      }
      return protocolError ? MqttDisconnectReasonCode.PROTOCOL_ERROR : null;
    } catch (IndexOutOfBoundsException | DecoderException malformed) {
      return MqttDisconnectReasonCode.MALFORMED_PACKET;
    }
  }

  private static MqttDisconnectReasonCode subscribePropertyError(ByteBuf subscribe) {
    try {
      subscribe.skipBytes(2); // Packet Identifier
      ByteBuf properties = subscribe.readSlice(readCanonicalVariableInteger(subscribe));
      boolean seenIdentifier = false;
      boolean invalidIdentifier = false;
      while (properties.isReadable()) {
        switch (readCanonicalVariableInteger(properties)) {
          case MqttProperties.SUBSCRIPTION_IDENTIFIER -> {
            int identifier = readCanonicalVariableInteger(properties);
            invalidIdentifier |= seenIdentifier || identifier == 0;
            seenIdentifier = true;
          }
          case MqttProperties.USER_PROPERTY -> {
            readUtf8String(properties);
            readUtf8String(properties);
          }
          default -> {
            return MqttDisconnectReasonCode.MALFORMED_PACKET;
          }
        }
      }
      return invalidIdentifier ? MqttDisconnectReasonCode.PROTOCOL_ERROR : null;
    } catch (IndexOutOfBoundsException | DecoderException malformed) {
      return MqttDisconnectReasonCode.MALFORMED_PACKET;
    }
  }

  private static ByteBuf readUtf8String(ByteBuf input) {
    int length = input.readUnsignedShort();
    ByteBuf value = input.readSlice(length);
    if (value.indexOf(0, length, (byte) 0) != -1 || !ByteBufUtil.isText(value, 0, length, StandardCharsets.UTF_8)) {
      throw new CorruptedFrameException("Invalid MQTT UTF-8 string");
    }
    return value;
  }

  private static void skipPropertyValue(ByteBuf properties, int id) {
    switch (id) {
      case MqttProperties.PAYLOAD_FORMAT_INDICATOR, MqttProperties.REQUEST_PROBLEM_INFORMATION,
             MqttProperties.REQUEST_RESPONSE_INFORMATION, MqttProperties.MAXIMUM_QOS,
             MqttProperties.RETAIN_AVAILABLE, MqttProperties.WILDCARD_SUBSCRIPTION_AVAILABLE,
             MqttProperties.SUBSCRIPTION_IDENTIFIER_AVAILABLE, MqttProperties.SHARED_SUBSCRIPTION_AVAILABLE ->
          properties.skipBytes(1);
        case MqttProperties.SERVER_KEEP_ALIVE, MqttProperties.TOPIC_ALIAS_MAXIMUM, MqttProperties.TOPIC_ALIAS,
             MqttProperties.RECEIVE_MAXIMUM ->
          properties.skipBytes(2);
        case MqttProperties.PUBLICATION_EXPIRY_INTERVAL, MqttProperties.SESSION_EXPIRY_INTERVAL,
             MqttProperties.WILL_DELAY_INTERVAL, MqttProperties.MAXIMUM_PACKET_SIZE -> properties.skipBytes(4);
        case MqttProperties.SUBSCRIPTION_IDENTIFIER -> readVariableInteger(properties);
        case MqttProperties.CONTENT_TYPE, MqttProperties.RESPONSE_TOPIC, MqttProperties.ASSIGNED_CLIENT_IDENTIFIER,
             MqttProperties.AUTHENTICATION_METHOD, MqttProperties.RESPONSE_INFORMATION,
             MqttProperties.SERVER_REFERENCE, MqttProperties.REASON_STRING,
             MqttProperties.CORRELATION_DATA, MqttProperties.AUTHENTICATION_DATA -> skipLengthPrefixed(properties);
        case MqttProperties.USER_PROPERTY -> {
          skipLengthPrefixed(properties);
          skipLengthPrefixed(properties);
        }
        default -> throw new CorruptedFrameException("Unknown MQTT property: " + id);
    }
  }

  private static void skipLengthPrefixed(ByteBuf input) {
    input.skipBytes(input.readUnsignedShort());
  }

  private static int readVariableInteger(ByteBuf input) {
    int value = 0;
    for (int digitIndex = 0; digitIndex < 4; digitIndex++) {
      int digit = input.readUnsignedByte();
      value |= (digit & 0x7F) << (7 * digitIndex);
      if ((digit & 0x80) == 0) return value;
    }
    throw new CorruptedFrameException("MQTT property integer exceeds four bytes");
  }

  private static int readCanonicalVariableInteger(ByteBuf input) {
    int start = input.readerIndex();
    int value = readVariableInteger(input);
    int extraBytes = input.readerIndex() - start - 1;
    if (extraBytes > 0 && value < (1 << (7 * extraBytes))) {
      throw new CorruptedFrameException("Non-minimal MQTT variable byte integer");
    }
    return value;
  }
}
