package com.wind.taiyi.common

object EventBusAddress {
  const val API_AUTH = "api.auth"
  const val REMOTE_DISTRIBUTE = "remote.distribute.message"
  const val RECEIVE_REMOTE_MESSAGE = "receive.remote.message"
  const val CONN_REMOTE_MESSAGE = "conn.remote.message"
  const val CONN_KICK_CLIENT = "conn.kick.client"
  const val MQTT_SESSION_CLEAR = "mqtt.session.clear"
  const val MQTT_SESSION_LOAD = "mqtt.session.load"
  const val MQTT_SESSION_SAVE = "mqtt.session.save"
  const val MQTT_SESSION_PREPARE = "mqtt.session.prepare.v2"
  const val MQTT_SESSION_EXPIRED = "mqtt.session.expired"
  const val MQTT_PUBLICATION_WAKE = "mqtt.publication.wake"
  const val RULE_ENGINE_EVENT = "rule.engine.event"
  const val ACL_CACHE_INVALIDATE = "acl.cache.invalidate"

  fun clientKickAddr(nodeId: String) = "$CONN_KICK_CLIENT.$nodeId"
  fun clientStatusAddr(nodeId: String) = "conn.user.status.$nodeId"
  fun sessionHandoffAddr(nodeId: String, nodeBootId: java.util.UUID) = "conn.session.handoff.$nodeId.$nodeBootId"

  fun distributeMessageAddr(nodeId: String) = "remote.distribute.message.$nodeId"
  fun publicationDeliveryAddr(nodeId: String) = "mqtt.publication.delivery.$nodeId"

  fun addSubscriptionAddr(nodeId: String) = "shard.add.subscription.$nodeId"

  fun removeSubscriptionAddr(nodeId: String) = "shard.remove.subscription.$nodeId"

  fun findSubscribersAddr(nodeId: String) = "shard.find.subscription.$nodeId"

  fun routeMessageAddr(nodeId: String) = "shard.route.message.$nodeId"
}
