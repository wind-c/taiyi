package com.wind.taiyi.verticles.transport.handler.other

import io.vertx.mqtt.messages.MqttMessage

class OtherMessage(val id: Int): MqttMessage {
  override fun messageId(): Int {
      return id
  }

}
