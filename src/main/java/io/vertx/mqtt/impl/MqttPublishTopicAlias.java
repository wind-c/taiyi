package io.vertx.mqtt.impl;

import io.netty.handler.codec.mqtt.MqttProperties;
import io.netty.handler.codec.mqtt.MqttPublishMessage;
import io.netty.handler.codec.mqtt.MqttPublishVariableHeader;
import io.netty.util.ReferenceCountUtil;
import io.vertx.mqtt.MqttEndpoint;
import io.vertx.mqtt.messages.codes.MqttDisconnectReasonCode;

import java.util.HashMap;
import java.util.Map;

/** Resolves inbound MQTT 5 aliases before Vert.x applies its own alias handling. */
final class MqttPublishTopicAlias {
  private final int maximum;
  private MqttEndpoint endpoint;
  private Map<Integer, String> topics;
  private boolean rejected;

  MqttPublishTopicAlias(int maximum) {
    this.maximum = maximum;
  }

  void setEndpoint(MqttEndpoint endpoint) {
    this.endpoint = endpoint;
  }

  void handleMessage(MqttServerConnection connection, Object message) {
    if (rejected) {
      ReferenceCountUtil.release(message);
      return;
    }
    if (!(message instanceof MqttPublishMessage publish) || !publish.decoderResult().isSuccess() ||
        endpoint == null || endpoint.protocolVersion() != 5) {
      connection.handleMessage(message);
      return;
    }

    MqttPublishVariableHeader header = publish.variableHeader();
    MqttProperties properties = header.properties();
    MqttProperties.MqttProperty<?> property = properties.getProperty(MqttProperties.TOPIC_ALIAS);
    String topic = header.topicName();
    if ((property == null && !topic.isEmpty()) || !endpoint.isConnected()) {
      connection.handleMessage(message);
      return;
    }
    if (property == null) {
      reject(publish, MqttDisconnectReasonCode.PROTOCOL_ERROR);
      return;
    }

    int alias = (Integer) property.value();
    if (alias < 1 || alias > maximum) {
      reject(publish, MqttDisconnectReasonCode.TOPIC_ALIAS_INVALID);
      return;
    }
    if (topic.isEmpty()) {
      topic = topics == null ? null : topics.get(alias);
      if (topic == null) {
        reject(publish, MqttDisconnectReasonCode.PROTOCOL_ERROR);
        return;
      }
    } else {
      if (topics == null) topics = new HashMap<>();
      topics.put(alias, topic);
    }

    MqttProperties forwarded = new MqttProperties();
    for (MqttProperties.MqttProperty<?> candidate : properties.listAll()) {
      if (candidate.propertyId() != MqttProperties.TOPIC_ALIAS) forwarded.add(candidate);
    }
    MqttPublishVariableHeader resolved = new MqttPublishVariableHeader(topic, header.packetId(), forwarded);
    // Vert.x consumes the original payload reference during synchronous handling.
    connection.handleMessage(new MqttPublishMessage(publish.fixedHeader(), resolved, publish.payload()));
  }

  boolean rejectInvalidPacket(MqttPropertyGuard.PacketRejection rejection) {
    if (rejected) return true;
    if (endpoint == null || !endpoint.isConnected()) return false;
    reject(rejection.reason());
    // Preserve the endpoint's decoder error callback after initiating the wire close.
    if (rejection.failure() != null && endpoint instanceof MqttEndpointImpl nativeEndpoint) {
      nativeEndpoint.handleException(rejection.failure());
    }
    return true;
  }

  private void reject(MqttPublishMessage publish, MqttDisconnectReasonCode reason) {
    // The packet will not reach Vert.x's normal payload handling.
    publish.release();
    reject(reason);
  }

  private void reject(MqttDisconnectReasonCode reason) {
    rejected = true;
    topics = null;
    endpoint.disconnect(reason, MqttProperties.NO_PROPERTIES);
  }
}
