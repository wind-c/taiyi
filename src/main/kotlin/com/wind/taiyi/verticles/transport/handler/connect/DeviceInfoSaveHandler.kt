package com.wind.taiyi.verticles.transport.handler.connect

import com.wind.taiyi.Application
import com.wind.taiyi.common.ConnProperties
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.MqttPropertyWrapper.getUserProps
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.utils.awaitBlockingUnordered
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import kotlinx.coroutines.sync.withLock

/**
 * 设备信息保存处理器
 */
class DeviceInfoSaveHandler(
    private val storageManager: StorageManager
) : StepHandler<ConnectMessage>() {
    private val clientManager = Application.clientManager

    override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
        val endpoint = context.message.endpoint
        val clientId = endpoint.clientIdentifier()
        val client = clientManager.getClient(clientId)
        if (client == null || client.endpoint !== endpoint) {
            context.terminate()
            return
        }
        val owner = requireNotNull(client.sessionOwner) { "Device metadata requires an activated session" }
        val clientRecord = ClientRecord(clientId, true, nodeId = owner.nodeId)
        when(endpoint.protocolVersion()) {
            4 -> { // MQTT 3.1.1 device metadata may follow the username.
                endpoint.auth()?.username?.let {
                    val parts = it.split(";")
                    clientRecord.deviceType = parts.getOrNull(1) ?: "unknown"
                    clientRecord.deviceModel = parts.getOrNull(2) ?: "unknown"
                    clientRecord.firmwareVersion = parts.getOrNull(3) ?: "unknown"
                }
            }
            5 -> { // MQTT 5.0, Carry device information through connect properties
                endpoint.connectProperties().getUserProps().forEach {
                    when(it.key) {
                        ConnProperties.DEVICE_TYPE -> clientRecord.deviceType = it.value
                        ConnProperties.DEVICE_MODEL -> clientRecord.deviceModel = it.value
                        ConnProperties.FIRMWARE_VERSION -> clientRecord.firmwareVersion = it.value
                    }
                }
            }
        }

        try {
            // 存储写入是阻塞 IO（Ignite），卸载到 worker 线程避免阻塞 event loop
            val current = clientManager.withSessionPreparation(clientId) {
                client.sessionMutationMutex.withLock {
                    if (clientManager.getClient(clientId) !== client || !client.isConnected()) false
                    else {
                        // Finalization takes this mutation lock before changing the owner to
                        // DRAINING. An entered physical metadata write must finish first.
                        withContext(NonCancellable) {
                            awaitBlockingUnordered {
                                storageManager.ownedSessionStorage.updateClient(owner, clientRecord)
                            }
                        }
                        true
                    }
                }
            }
            if (!current) {
                context.terminate()
                return
            }

            currentCoroutineContext().ensureActive()
            debug(clientId,"Device info and online status saved successfully.")
            // 继续执行下一个处理器
            next()
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            context.terminate()
            error(clientId, "Device info and online status saving failed.", e)
            client.closeEndpoint()
        }

    }

}




