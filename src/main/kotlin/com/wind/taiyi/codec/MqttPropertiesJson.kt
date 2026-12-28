package com.wind.taiyi.codec

import com.wind.taiyi.utils.MqttPropertyWrapper.MqttPropType
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import java.util.Base64

object MqttPropertiesJson {

    // Mapping of property types to handlers
    private enum class PropertyHandler {
        INTEGER,
        STRING,
        BINARY,
        USER
    }

    private val PROPERTY_TYPE_MAP: Map<Int, PropertyHandler> = buildMap {
        // Integer properties
        listOf(
            MqttPropType.PAYLOAD_FORMAT_INDICATOR,
            MqttPropType.REQUEST_PROBLEM_INFORMATION,
            MqttPropType.REQUEST_RESPONSE_INFORMATION,
            MqttPropType.MAXIMUM_QOS,
            MqttPropType.RETAIN_AVAILABLE,
            MqttPropType.WILDCARD_SUBSCRIPTION_AVAILABLE,
            MqttPropType.SUBSCRIPTION_IDENTIFIER_AVAILABLE,
            MqttPropType.SHARED_SUBSCRIPTION_AVAILABLE,
            MqttPropType.SERVER_KEEP_ALIVE,
            MqttPropType.RECEIVE_MAXIMUM,
            MqttPropType.TOPIC_ALIAS_MAXIMUM,
            MqttPropType.TOPIC_ALIAS,
            MqttPropType.PUBLICATION_EXPIRY_INTERVAL,
            MqttPropType.SESSION_EXPIRY_INTERVAL,
            MqttPropType.WILL_DELAY_INTERVAL,
            MqttPropType.MAXIMUM_PACKET_SIZE,
            MqttPropType.SUBSCRIPTION_IDENTIFIER
        ).forEach { put(it.getPropertyId(), PropertyHandler.INTEGER) }

        // String properties
        listOf(
            MqttPropType.CONTENT_TYPE,
            MqttPropType.RESPONSE_TOPIC,
            MqttPropType.ASSIGNED_CLIENT_IDENTIFIER,
            MqttPropType.AUTHENTICATION_METHOD,
            MqttPropType.RESPONSE_INFORMATION,
            MqttPropType.SERVER_REFERENCE,
            MqttPropType.REASON_STRING
        ).forEach { put(it.getPropertyId(), PropertyHandler.STRING) }

        // Binary properties
        listOf(
            MqttPropType.CORRELATION_DATA,
            MqttPropType.AUTHENTICATION_DATA
        ).forEach { put(it.getPropertyId(), PropertyHandler.BINARY) }

        // User property
        put(MqttPropType.USER_PROPERTY.getPropertyId(), PropertyHandler.USER)
    }

    /**
     * Convert MqttProperties to JsonArray with proper user property handling
     */
    fun toJson(properties: MqttProperties): JsonArray {
        val array = JsonArray()
        for (prop in properties.listAll()) {
            when (prop) {
                is MqttProperties.UserProperties -> {
                    // Handle multiple user properties separately
                    for (kv in prop.value()) {
                        array.add(JsonObject()
                          .put("id", prop.propertyId())
                          .put("key", kv.key)
                          .put("val", kv.value))
                    }
                }
                else -> array.add(propertyToJson(prop))
            }
        }
        return array
    }

    /**
     * Convert individual MqttProperty to JsonObject
     */
    private fun propertyToJson(prop: MqttProperties.MqttProperty<*>): JsonObject {
        val obj = JsonObject()
        when (prop) {
            is MqttProperties.StringProperty,
            is MqttProperties.IntegerProperty -> {
                obj.put("id", prop.propertyId())
                obj.put("val", prop.value())
            }
            is MqttProperties.BinaryProperty -> {
                obj.put("id", prop.propertyId())
                val value = Base64.getEncoder().encodeToString(prop.value())
                obj.put("val", value)
            }
            // Note: UserProperties are handled separately in propertiesToJson
        }
        return obj
    }

    /**
     * Convert JsonArray back to MqttProperties
     */
    fun fromJson(array: JsonArray): MqttProperties {
        val props = MqttProperties()
        for (item in array) {
            props.add(propertyFromJson(item as JsonObject))
        }
        return props
    }

    /**
     * Convert individual JsonObject back to MqttProperty with enhanced error handling
     */
    private fun propertyFromJson(obj: JsonObject): MqttProperties.MqttProperty<*> {
        val id = obj.getInteger("id") ?: throw IllegalArgumentException("Property ID is required")
        val handler = PROPERTY_TYPE_MAP[id]
            ?: throw IllegalArgumentException("Unsupported property ID: $id")

        return when (handler) {
            PropertyHandler.INTEGER -> MqttProperties.IntegerProperty(id, obj.getInteger("val"))
            PropertyHandler.STRING -> MqttProperties.StringProperty(id, obj.getString("val"))
            PropertyHandler.BINARY -> MqttProperties.BinaryProperty(
                id,
                Base64.getDecoder().decode(obj.getString("val"))
            )
            PropertyHandler.USER -> {
                val key = obj.getString("key")
                MqttProperties.UserProperty(key, obj.getString("val"))
            }
        }
    }

}
