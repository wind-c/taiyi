package com.wind.taiyi.verticles.transport

import io.vertx.core.Vertx
import io.vertx.mqtt.MqttWill
import kotlinx.coroutines.launch
import kotlinx.coroutines.CoroutineScope
import org.slf4j.LoggerFactory
import com.wind.taiyi.utils.MqttMessageBuilder
import com.wind.taiyi.common.ClientManager
import io.vertx.mqtt.messages.MqttPublishMessage
import java.util.concurrent.ConcurrentHashMap

/**
 * Will Message Delayer
 * Responsible for handling MQTT 5.0 Will Delay Interval feature
 */
class WillMessageDelayer(
  private val vertx: Vertx,
  private val coroutineScope: CoroutineScope,
  private val clientManager: ClientManager,
  private val remoteDistributor: (clientId: String, MqttPublishMessage) -> Unit)
{

    private val logger = LoggerFactory.getLogger(WillMessageDelayer::class.java)

    // Map to store delayed tasks: clientId -> timerId
    private val delayedWillTasks = ConcurrentHashMap<String, Long>()

    /**
     * Handles will messages when a client disconnects
     */
    fun processWillMessage(clientId:String, willDelayInterval: Int, willMessage: MqttWill?) {
        try {
            willMessage?.let{
                if (willDelayInterval > 0) {
                    scheduleDelayedWillMessage(clientId, willDelayInterval, willMessage)
                } else {
                    sendWillMessageImmediately(clientId, willMessage)
                }
            }
        } catch (e: Exception) {
            logger.error("Error processing will message for client: $clientId", e)
        }
    }

    /**
     * Cancels pending will message when client reconnects
     */
    fun cancelPendingWillMessage(clientId: String) {
        delayedWillTasks.remove(clientId)?.let { timerId ->
            try {
                vertx.cancelTimer(timerId)
                logger.debug("Cancelled pending will message for client: $clientId")
            } catch (e: Exception) {
                logger.warn("Failed to cancel will message timer for client: $clientId", e)
            }
        }
    }

    /**
     * Schedules delayed sending of will message
     */
    private fun scheduleDelayedWillMessage(clientId: String, willDelayInterval: Int, willMessage: MqttWill) {
        try {
            logger.info("Scheduling will message for client: $clientId with delay: ${willDelayInterval}s")

            // Cancel previous delayed task if exists
            cancelPendingWillMessage(clientId)

            // Schedule delayed task using Vert.x timer
            val timerId = vertx.setTimer(willDelayInterval.toLong()) {
                coroutineScope.launch {
                    try {
                        // Check if the client has reconnected during the delay period
                        val currentClient = clientManager.getClient(clientId)
                        if (currentClient == null || !currentClient.isConnected()) {
                            // Client has not reconnected, send will message
                            logger.info("Sending delayed will message for client: $clientId")
                            sendWillMessageImmediately(clientId, willMessage)
                        } else {
                            // Client reconnected, will message cancelled
                            logger.info("Client $clientId reconnected, cancelling will message")
                        }

                        // Clean up task record
                        delayedWillTasks.remove(clientId)
                    } catch (e: Exception) {
                        logger.error("Error sending delayed will message for client: $clientId", e)
                    }
                }
            }

            // Save timer ID
            delayedWillTasks[clientId] = timerId

        } catch (e: Exception) {
            logger.error("Error scheduling delayed will message for client: $clientId", e)
            // Scheduling failed, send immediately
            sendWillMessageImmediately(clientId, willMessage)
        }
    }

    /**
     * Sends will message immediately
     */
    private fun sendWillMessageImmediately(clientId: String, willMessage: MqttWill) {
        try {
            logger.info("Sending will message immediately for client: $clientId")
            remoteDistributor(clientId, MqttMessageBuilder.willMessageToPublishMessage(willMessage))
            logger.debug("Will message sent for client: $clientId")
        } catch (e: Exception) {
            logger.error("Error sending will message for client: $clientId", e)
        }
    }

    /**
     * Clears all pending will messages (used during shutdown)
     */
    fun clear() {
        delayedWillTasks.values.forEach { timerId ->
            try {
                vertx.cancelTimer(timerId)
            } catch (e: Exception) {
                logger.warn("Failed to cancel timer during cleanup", e)
            }
        }
        delayedWillTasks.clear()
        logger.info("Will message delay processor cleaned up")
    }
}
