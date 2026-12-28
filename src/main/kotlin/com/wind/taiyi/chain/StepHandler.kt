package com.wind.taiyi.chain

import io.vertx.core.internal.logging.LoggerFactory
import io.vertx.mqtt.messages.MqttMessage

/**
 * Abstract class for step handler
 */
abstract class StepHandler<T: MqttMessage> {
    protected val logger = LoggerFactory.getLogger(this::class.java)!!

    internal open val runsBeforeDefaultTail: Boolean get() = false

    // Core processing method (must be implemented by subclasses)
    abstract suspend fun handle(context: ChainContext<T>, next: suspend () -> Unit)

    /**
     * Output info level log
     * @param clientId Client ID
     * @param content Log content
     */
    protected fun info(clientId: String, content: String) {
        logger.info("Client: $clientId - $content")
    }

    /**
     * Output warn level log
     */
    protected fun warn(clientId: String, content: String) {
        logger.warn("Client: $clientId - $content")
    }

    /**
     * Output error level log (with exception stack trace)
     */
    protected fun error(clientId: String, content: String, e: Throwable) {
        logger.error("Client: $clientId - $content", e)
    }

    /**
     * Output debug level log
     */
    protected fun debug(clientId: String, content: String) {
        if (logger.isDebugEnabled) {
            logger.debug("Client: $clientId - $content")
        }
    }
}
