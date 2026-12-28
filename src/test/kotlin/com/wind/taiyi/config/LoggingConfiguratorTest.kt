package com.wind.taiyi.config

import ch.qos.logback.classic.AsyncAppender
import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.LoggerContext
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.slf4j.Logger.ROOT_LOGGER_NAME

class LoggingConfiguratorTest {

    @Test
    fun `configures levels and non blocking async appender from logging config`() {
        val context = LoggerContext()
        val config = LoggingConfig.fromJson(
            JsonObject()
                .put("level", JsonObject()
                    .put("root", "WARN")
                    .put("com.wind.taiyi", "INFO")
                    .put("io.vertx", "WARN")
                    .put("org.apache.ignite", "ERROR")
                    .put("org.apache.camel", "WARN")
                    .put("io.micrometer", "WARN")
                )
                .put("appenders", JsonObject()
                    .put("console", JsonObject().put("enabled", true))
                    .put("file", JsonObject()
                        .put("enabled", true)
                        .put("path", "build/test-logs/taiyi.log")
                        .put("totalSizeCap", "2GB")
                    )
                    .put("async", JsonObject()
                        .put("enabled", true)
                        .put("queueSize", 16384)
                        .put("discardingThreshold", 0)
                        .put("neverBlock", true)
                    )
                )
        )

        try {
            LoggingConfigurator.configure(context, config)

            assertEquals(Level.WARN, context.getLogger(ROOT_LOGGER_NAME).level)
            assertEquals(Level.INFO, context.getLogger("com.wind.taiyi").level)
            assertEquals(Level.WARN, context.getLogger("io.vertx").level)
            assertEquals(Level.ERROR, context.getLogger("org.apache.ignite").level)

            val root = context.getLogger(ROOT_LOGGER_NAME)
            val asyncConsole = root.getAppender("ASYNC_CONSOLE")
            val asyncFile = root.getAppender("ASYNC_FILE")
            assertNotNull(asyncConsole)
            assertNotNull(asyncFile)
            assertTrue(asyncConsole is AsyncAppender)
            asyncConsole as AsyncAppender
            assertTrue(asyncConsole.isNeverBlock)
            assertEquals(16384, asyncConsole.queueSize)
        } finally {
            context.stop()
        }
    }
}
