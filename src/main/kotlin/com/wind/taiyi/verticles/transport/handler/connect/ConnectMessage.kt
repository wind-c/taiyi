package com.wind.taiyi.verticles.transport.handler.connect

import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.MqttInboundFlowControl
import io.vertx.mqtt.messages.MqttMessage
import io.vertx.mqtt.MqttEndpoint

class ConnectMessage(
    val endpoint: MqttEndpoint,
    val admission: ClientManager.ConnectionAdmission? = null,
    val inboundFlowControl: MqttInboundFlowControl? = null
): MqttMessage {
    var rejected = false

    override fun messageId(): Int {
        return endpoint.hashCode()
    }

    override fun toString(): String {
        return endpoint.clientIdentifier()
    }
}
