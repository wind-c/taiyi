package com.wind.taiyi.config

import ch.qos.logback.classic.AsyncAppender
import ch.qos.logback.classic.Level
import ch.qos.logback.classic.LoggerContext
import ch.qos.logback.classic.encoder.PatternLayoutEncoder
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.Appender
import ch.qos.logback.core.ConsoleAppender
import ch.qos.logback.core.rolling.RollingFileAppender
import ch.qos.logback.core.rolling.SizeAndTimeBasedRollingPolicy
import ch.qos.logback.core.util.FileSize
import org.slf4j.Logger.ROOT_LOGGER_NAME
import org.slf4j.LoggerFactory

/**
 * 将 logging.yaml 中的级别和 appender 配置应用到 Logback。
 *
 * logback.xml 只作为启动阶段的兜底配置；配置加载完成后以 YAML 为准，
 * 避免出现“YAML 看起来生效、实际仍使用 logback.xml”的双份配置问题。
 */
object LoggingConfigurator {

    fun configure(config: LoggingConfig) {
        val context = LoggerFactory.getILoggerFactory() as? LoggerContext ?: return
        configure(context, config)
    }

    internal fun configure(context: LoggerContext, config: LoggingConfig) {
        // Do not call context.reset(): Application/ConfigLoader loggers already exist.
        // Reset would orphan them from the new root logger. Detach/stop the bootstrap
        // appenders instead so existing logger references keep working.
        val root = context.getLogger(ROOT_LOGGER_NAME)
        root.iteratorForAppenders().asSequence().toList().forEach { appender ->
            root.detachAppender(appender)
            stopAppender(appender)
        }

        val console = if (config.appenders.console.enabled) {
            createConsoleAppender(context, config.appenders.console)
        } else {
            null
        }
        val file = if (config.appenders.file.enabled) {
            createFileAppender(context, config.appenders.file)
        } else {
            null
        }

        if (config.appenders.async.enabled) {
            console?.let {
                root.addAppender(createAsyncAppender(context, "ASYNC_CONSOLE", it, config.appenders.async))
            }
            file?.let {
                root.addAppender(createAsyncAppender(context, "ASYNC_FILE", it, config.appenders.async))
            }
        } else {
            console?.let { root.addAppender(it) }
            file?.let { root.addAppender(it) }
        }

        root.level = Level.toLevel(config.level.root, Level.INFO)
        context.getLogger("com.wind.taiyi").level =
            Level.toLevel(config.level.taiyiPackage, Level.INFO)
        context.getLogger("io.vertx").level =
            Level.toLevel(config.level.vertx, Level.WARN)
        context.getLogger("org.apache.ignite").level =
            Level.toLevel(config.level.ignite, Level.ERROR)
        context.getLogger("org.apache.camel").level =
            Level.toLevel(config.level.camel, Level.WARN)
        context.getLogger("io.micrometer").level =
            Level.toLevel(config.level.micrometer, Level.WARN)

        // Ignite 拓扑变化时内部日志非常嘈杂，保持与兜底配置一致的抑制策略。
        context.getLogger("org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi").level = Level.OFF
        context.getLogger("org.apache.ignite.internal.processors.cache.query").level = Level.ERROR
        context.getLogger("org.apache.ignite.internal.managers.collision").level = Level.ERROR
        context.getLogger("org.apache.ignite.internal.pagemem").level = Level.ERROR
        context.getLogger("org.apache.ignite.internal.processors.cache.distributed").level = Level.ERROR
        context.getLogger("org.apache.ignite.internal.processors.query").level = Level.ERROR
        context.getLogger("io.micrometer.prometheus").level = Level.ERROR
        context.getLogger("io.micrometer.core").level = Level.ERROR

        if (!context.isStarted) {
            context.start()
        }
    }

    private fun stopAppender(appender: Appender<ILoggingEvent>) {
        if (appender is AsyncAppender) {
            appender.detachAndStopAllAppenders()
        }
        appender.stop()
    }

    private fun createAsyncAppender(
        context: LoggerContext,
        name: String,
        appender: ch.qos.logback.core.Appender<ILoggingEvent>,
        config: AsyncAppenderConfig
    ): AsyncAppender {
        val async = AsyncAppender()
        async.context = context
        async.name = name
        async.queueSize = config.queueSize.coerceAtLeast(256)
        async.discardingThreshold = config.discardingThreshold
        async.isNeverBlock = config.neverBlock
        async.isIncludeCallerData = config.includeCallerData
        async.addAppender(appender)
        async.start()
        return async
    }

    private fun createConsoleAppender(
        context: LoggerContext,
        config: ConsoleAppenderConfig
    ): ConsoleAppender<ILoggingEvent> {
        val encoder = PatternLayoutEncoder()
        encoder.context = context
        encoder.pattern = config.pattern
        encoder.start()

        val appender = ConsoleAppender<ILoggingEvent>()
        appender.context = context
        appender.name = "CONSOLE"
        appender.encoder = encoder
        appender.start()
        return appender
    }

    private fun createFileAppender(
        context: LoggerContext,
        config: FileAppenderConfig
    ): RollingFileAppender<ILoggingEvent> {
        val encoder = PatternLayoutEncoder()
        encoder.context = context
        encoder.pattern = config.pattern
        encoder.start()

        val appender = RollingFileAppender<ILoggingEvent>()
        appender.context = context
        appender.name = "FILE"
        appender.file = config.path
        appender.encoder = encoder

        val policy = SizeAndTimeBasedRollingPolicy<ILoggingEvent>()
        policy.context = context
        policy.setParent(appender)
        policy.setFileNamePattern("${config.path}.%d{yyyy-MM-dd}.%i.log.gz")
        policy.setMaxFileSize(FileSize.valueOf(config.maxFileSize))
        policy.setMaxHistory(config.maxHistory.coerceAtLeast(1))
        policy.setTotalSizeCap(FileSize.valueOf(config.totalSizeCap))
        policy.setCleanHistoryOnStart(true)
        policy.start()

        appender.rollingPolicy = policy
        appender.start()
        return appender
    }
}
