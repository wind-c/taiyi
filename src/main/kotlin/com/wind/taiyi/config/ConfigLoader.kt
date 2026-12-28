package com.wind.taiyi.config

import com.wind.taiyi.utils.awaitBlockingUnordered
import io.vertx.config.ConfigRetriever
import io.vertx.config.ConfigRetrieverOptions
import io.vertx.config.ConfigStoreOptions
import io.vertx.core.Vertx
import io.vertx.core.file.FileSystemException
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.nio.file.NoSuchFileException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/**
 * Configuration Loader - Supports multi-file configuration loading
 */
object ConfigLoader{
    private val logger = LoggerFactory.getLogger(ConfigLoader::class.java)

    private data class ConfigSource(val path: String, val external: Boolean, val profile: Boolean)

    // 配置文件列表
    private val configFiles = listOf(
        "vertx.yaml",
        "verticles.yaml",
        "mqtt.yaml",
        "api.yaml",
        "health.yaml",
        "metrics.yaml",
        "tracing.yaml",
        "ignite_cluster.yaml",
        "ignite_standalone.yaml",
        "logging.yaml",
        "limits.yaml",
        "security.yaml",
        "integrations.yaml"
    )


    /**
     * Load and validate configuration from external sources
     */
    suspend fun loadAndValidateExternalConfig(vertx: Vertx): TaiyiConfig {
        currentCoroutineContext().ensureActive()
        val configDir = System.getProperty("config.dir", "config")
        logger.info("Loading configuration from: $configDir")

        val config = loadConfig(vertx, configDir)
        logger.info("Configuration loaded successfully")

        validateConfig(config)
        currentCoroutineContext().ensureActive()
        return config
    }

    /**
     * Validate configuration
     */
    suspend fun validateConfig(config: TaiyiConfig) {
        val validationResult = ConfigValidator().validate(config)
        validationResult.logResults(logger)

        if (!validationResult.isValid) {
            logger.error("Configuration validation failed")
            throw IllegalStateException("Invalid configuration: ${validationResult.errors}")
        }
    }

    /**
     * 加载所有配置文件并合并
     */
    suspend fun loadConfig(vertx: Vertx, configDir: String = "config"): TaiyiConfig {
        currentCoroutineContext().ensureActive()
        val mergedConfig = JsonObject()

        try {
            val environment = RuntimeProfile.current()
            val sources = selectSources(vertx, configDir, environment)
            for (source in sources) {
              val config = loadSingleConfig(vertx, source.path, required = source.external)
              if (config != null) {
                mergedConfig.mergeIn(config, true)
                logger.info("Loaded configuration from: ${source.path}")
              } else {
                logger.debug("Optional configuration not found: ${source.path}")
              }
            }

            currentCoroutineContext().ensureActive()
            val config = TaiyiConfig.fromJson(mergedConfig)
            currentCoroutineContext().ensureActive()
            return config
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (e: Exception) {
            logger.error("Failed to load configuration", e)
            throw e
        }
    }

  /**
     * 加载单个配置文件
     */
    private suspend fun loadSingleConfig(vertx: Vertx, configPath: String, required: Boolean): JsonObject? {
        return try {
            currentCoroutineContext().ensureActive()
            // Use the same asynchronous external/classpath resolver as the file store.
            // Only a missing source is optional; access and other I/O errors must fail.
            try {
                vertx.fileSystem().props(configPath).coAwait()
            } catch (failure: FileSystemException) {
                if (!required && generateSequence<Throwable>(failure) { it.cause }.any { it is NoSuchFileException }) {
                    currentCoroutineContext().ensureActive()
                    logger.debug("Configuration file not found: $configPath")
                    return null
                }
                throw failure
            }
            currentCoroutineContext().ensureActive()

            val store = ConfigStoreOptions()
                .setType("file")
                .setFormat("yaml")
                .setConfig(JsonObject().put("path", configPath))

            val retriever = ConfigRetriever.create(vertx, ConfigRetrieverOptions().setScanPeriod(0).addStore(store))
            var closeFailure: Throwable? = null
            val result = try {
                runCatching { retriever.config.coAwait() }
            } finally {
                closeFailure = withContext(NonCancellable) {
                    runCatching { retriever.close().coAwait() }.exceptionOrNull()
                }
            }
            val failure = runCatching { currentCoroutineContext().ensureActive() }.exceptionOrNull()
                ?: result.exceptionOrNull()
            if (failure != null) {
                closeFailure?.let { if (it !== failure) failure.addSuppressed(it) }
                throw failure
            }
            closeFailure?.let { throw it }
            expandPlaceholders(result.getOrThrow())
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            throw IllegalStateException("Failed to load configuration from: $configPath", e)
        }
    }

    private fun expandPlaceholders(json: JsonObject): JsonObject {
        json.fieldNames().forEach { field ->
            json.put(field, expandValue(json.getValue(field)))
        }
        return json
    }

    private fun expandValue(value: Any?): Any? = when (value) {
        is JsonObject -> expandPlaceholders(value)
        is JsonArray -> JsonArray(value.map { expandValue(it) })
        is String -> PLACEHOLDER_PATTERN.replace(value) { match ->
            val name = match.groupValues[1]
            // A present empty default is different from an absent default.
            System.getenv(name) ?: System.getProperty(name) ?: match.groups[2]?.value ?: match.value
        }
        else -> value
    }

    private val PLACEHOLDER_PATTERN = Regex("\\$\\{([A-Za-z_][A-Za-z0-9_]*)(?::([^}]*))?}")

    private suspend fun selectSources(vertx: Vertx, configDir: String, environment: String): List<ConfigSource> {
        // Inspect native paths before the resolver can extract any classpath resources.
        val sources = vertx.orCreateContext.awaitBlockingUnordered {
            listOf(configDir to false, "$configDir/$environment" to true).flatMap { (directory, profile) ->
                configFiles.map { file ->
                    val configPath = "$directory/$file"
                    val path = Path.of(configPath)
                    val external = try {
                        Files.readAttributes(path, BasicFileAttributes::class.java)
                        true
                    } catch (missing: NoSuchFileException) {
                        false
                    } catch (failure: Exception) {
                        throw IllegalStateException("Failed to inspect configuration source: $configPath", failure)
                    }
                    val readPath = if (external && !path.isAbsolute) path.toAbsolutePath().toString() else configPath
                    ConfigSource(readPath, external, profile)
                }
            }
        }
        // Stable ordering keeps filename precedence within each source/profile tier.
        return sources.sortedWith(compareBy<ConfigSource> { it.external }.thenBy { it.profile })
    }

}
