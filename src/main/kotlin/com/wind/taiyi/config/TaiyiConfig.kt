package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import java.net.URI
import java.net.URISyntaxException

/**
 * 主配置类
 */
data class TaiyiConfig(
  val vertx: VertxConfig,
  val verticles: AllVerticleConfig,
  val mqtt: MqttServerConfig,
  val api: ApiConfig,
  val metrics: MetricsConfig,
  val tracing: TracingConfig,
  val igniteCluster: IgniteConfig,
  val igniteStandalone: IgniteConfig,
  val logging: LoggingConfig,
  val security: MqttAuthConfig,
  val integrations: IntegrationsConfig,
  val health: HealthConfig = HealthConfig.fromJson(JsonObject()),
  val advertisedEndpoints: AdvertisedEndpointsConfig = AdvertisedEndpointsConfig(),
  val storageLimits: StorageLimits = StorageLimits()
) {
    companion object {
        fun fromJson(json: JsonObject): TaiyiConfig {
            return TaiyiConfig(
                vertx = VertxConfig.fromJson(json.getJsonObject("vertx", JsonObject())),
                verticles = AllVerticleConfig.fromJson(json.getJsonObject("verticles", JsonObject())),
                mqtt = MqttServerConfig.fromJson(json.getJsonObject("mqtt", JsonObject())),
                api = ApiConfig.fromJson(json.getJsonObject("api", JsonObject())),
                metrics = MetricsConfig.fromJson(json.getJsonObject("metrics", JsonObject())),
                tracing = TracingConfig.fromJson(json.getJsonObject("tracing", JsonObject())),
                igniteCluster = IgniteConfig.fromJson(json.getJsonObject("igniteCluster", JsonObject())),
                igniteStandalone = IgniteConfig.fromJson(json.getJsonObject("igniteStandalone", JsonObject())),
                logging = LoggingConfig.fromJson(json.getJsonObject("logging", JsonObject())),
                security = MqttAuthConfig.fromJson(json.getJsonObject("security", JsonObject())),
                integrations = IntegrationsConfig.fromJson(json.getJsonObject("integrations", JsonObject())),
                health = HealthConfig.fromJson(json.getJsonObject("health", JsonObject())),
                advertisedEndpoints = AdvertisedEndpointsConfig.fromJson(
                    json.getJsonObject("advertisedEndpoints", JsonObject())),
                storageLimits = StorageLimits.fromJson(json.getJsonObject("storageLimits", JsonObject()))
            )
        }
    }
}

data class AdvertisedEndpointsConfig(
    val host: String? = null,
    val mqttTcpPort: Int? = null,
    val mqttWsPort: Int? = null,
    val apiPort: Int? = null
) {
    internal fun resolve(config: TaiyiConfig, listenApiPort: Int = config.api.port): JsonObject {
        val eventBus = config.vertx.eventBus
        val advertisedHost = host ?: listOfNotNull(eventBus.clusterPublicHost, config.mqtt.tcp.host, eventBus.host)
            .firstOrNull(::isUsableHost)
            ?: if (config.vertx.cluster.enabled) null else "127.0.0.1"
        return JsonObject()
            .put("host", advertisedHost)
            .put("mqttTcpPort", mqttTcpPort ?: config.mqtt.tcp.port)
            .put("mqttWsPort", mqttWsPort ?: config.mqtt.websocket.port)
            .put("apiPort", apiPort ?: listenApiPort)
    }

    companion object {
        internal fun fromJson(json: JsonObject): AdvertisedEndpointsConfig {
            val host = json.getString("host")
            require(host == null || isUsableHost(host)) {
                "advertisedEndpoints.host must be a concrete hostname or IP address"
            }
            fun port(name: String): Int? = json.getValue(name)?.let { value ->
                val parsed = value.toString().toIntOrNull()
                require(parsed != null && parsed in 1..65535) {
                    "advertisedEndpoints.$name must be a port between 1 and 65535"
                }
                parsed
            }
            return AdvertisedEndpointsConfig(host, port("mqttTcpPort"), port("mqttWsPort"), port("apiPort"))
        }

        private val WILDCARD_HOSTS = setOf("0.0.0.0", "::", "[::]", "*")

        private fun isUsableHost(host: String): Boolean {
            if (host.isBlank() || host in WILDCARD_HOSTS) return false
            return try {
                val parsed = URI(null, null, host, -1, null, null, null).host
                parsed == host || parsed == "[$host]"
            } catch (_: URISyntaxException) {
                false
            }
        }
    }
}

