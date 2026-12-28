package com.wind.taiyi.storage.ignite

import org.apache.ignite.cluster.ClusterNode
import org.apache.ignite.spi.IgniteNodeValidationResult
import org.apache.ignite.spi.IgniteSpiContext
import org.apache.ignite.spi.discovery.tcp.TcpDiscoveryIoSession
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.messages.TcpDiscoveryCheckFailedMessage
import org.apache.ignite.spi.discovery.tcp.messages.TcpDiscoveryNodeAddedMessage

internal const val SESSION_HEADER_UID_ATTRIBUTE = "taiyi.session-header-uid"

/** Enforces compatibility at the two discovery entry points that precede cache data decoding. */
internal class SessionDiscoverySpi : TcpDiscoverySpi() {
    @Volatile
    private var validatingContext: IgniteSpiContext? = null

    init {
        setName(TcpDiscoverySpi::class.java.simpleName)
    }

    override fun onContextInitialized0(spiCtx: IgniteSpiContext) {
        validatingContext = object : IgniteSpiContext by spiCtx {
            override fun validateNode(node: ClusterNode): IgniteNodeValidationResult? {
                val reason = incompatibility(node)
                return if (reason == null) spiCtx.validateNode(node) else IgniteNodeValidationResult(node.id(), reason)
            }
        }
        super.onContextInitialized0(spiCtx)
    }

    override fun getSpiContext(): IgniteSpiContext {
        val context = super.getSpiContext()
        return validatingContext ?: context
    }

    override fun onContextDestroyed0() {
        validatingContext = null
        super.onContextDestroyed0()
    }

    @Suppress("UNCHECKED_CAST")
    override fun <T> readMessage(session: TcpDiscoveryIoSession, timeout: Long): T {
        val message = super.readMessage<T>(session, timeout)
        if (message is TcpDiscoveryNodeAddedMessage && message.node().id() == localNode.id()) {
            val reason = message.topology()?.firstNotNullOfOrNull(::incompatibility) ?: return message
            // The join reader accepts a discovery message here. Use its normal startup refusal path.
            return TcpDiscoveryCheckFailedMessage(message.creatorNodeId(), reason) as T
        }
        return message
    }

    private fun incompatibility(node: ClusterNode): String? {
        val schema = node.attribute<Any>(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE)
        val uid = node.attribute<Any>(SESSION_HEADER_UID_ATTRIBUTE)
        return if (schema == LegacySessionMigrationGuard.SCHEMA_VERSION && uid == sessionHeaderSerialVersionUid) null
        else "Incompatible Session discovery on node ${node.consistentId()}: " +
            "expected schema ${LegacySessionMigrationGuard.SCHEMA_VERSION} and SessionHeader UID $sessionHeaderSerialVersionUid, " +
            "received schema ${schema ?: "missing"} and UID ${uid ?: "missing"}"
    }
}
