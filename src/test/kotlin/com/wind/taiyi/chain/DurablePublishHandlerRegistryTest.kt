package com.wind.taiyi.chain

import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.DurablePublishHandlerRef
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource

class DurablePublishHandlerRegistryTest {
    @Test
    fun `admitted tenant metadata reaches a durable handler without a live client`() = runBlocking<Unit> {
        val registry = HandlerRegistry()
        val deliveries = mutableListOf<List<String>>()
        registry.registerPublishAdmission(TenantAdmissionHandler(), HandlerPosition.FIRST)
        registry.registerDurablePublishHandler(object : DurablePublishHandler {
            override val id = "tenant-audit"
            override val version = 1
            override suspend fun handle(context: DurablePublishContext) {
                deliveries += listOf(
                    context.publicationId,
                    context.sourceClientId,
                    context.publicationMetadata().getString("tenant"),
                    context.publication.payload.decodeToString()
                )
            }
        })
        val publication = JsonPublishMessage(21, 2, false, false, "tenant/events", "payload".toByteArray())
        val admission = ChainContext(null, publication.toMqttPublishMessage())
        val version = registry.getVersion(MessageType.PUBLISH)

        registry.requireDurablePublishCompatible()
        HandlerChain<MqttPublishMessage>(MessageType.PUBLISH, handlerRegistry = registry).execute(admission)
        val extensions = registry.freezePublishExtensions(admission, version)
        registry.executeDurablePublishHandlers(
            DurablePublishContext("publication-21", "source-client", publication, extensions)
        )

        assertEquals(listOf(DurablePublishHandlerRef("tenant-audit", 1)), extensions.handlers)
        assertEquals(listOf(listOf("publication-21", "source-client", "tenant-a", "payload")), deliveries)
    }

    @Test
    fun `new publications use the latest registered handler version while accepted work keeps its original version`() = runBlocking<Unit> {
        val registry = HandlerRegistry()
        val deliveries = mutableListOf<String>()
        val publication = JsonPublishMessage(22, 2, false, false, "tenant/events", "payload".toByteArray())
        val admission = ChainContext(null, publication.toMqttPublishMessage())
        registry.registerDurablePublishHandler(object : DurablePublishHandler {
            override val id = "tenant-audit"
            override val version = 1
            override suspend fun handle(context: DurablePublishContext) {
                deliveries += "${context.publicationId}:v1"
            }
        })
        val acceptedExtensions = registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH))

        registry.registerDurablePublishHandler(object : DurablePublishHandler {
            override val id = "tenant-audit"
            override val version = 2
            override suspend fun handle(context: DurablePublishContext) {
                deliveries += "${context.publicationId}:v2"
            }
        })
        val newExtensions = registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH))

        assertEquals(listOf(DurablePublishHandlerRef("tenant-audit", 1)), acceptedExtensions.handlers)
        assertEquals(listOf(DurablePublishHandlerRef("tenant-audit", 2)), newExtensions.handlers)
        registry.executeDurablePublishHandlers(
            DurablePublishContext("accepted-before-update", "source-client", publication, acceptedExtensions)
        )
        registry.executeDurablePublishHandlers(
            DurablePublishContext("accepted-after-update", "source-client", publication, newExtensions)
        )
        assertEquals(listOf("accepted-before-update:v1", "accepted-after-update:v2"), deliveries)
    }

    @Test
    fun `removing the active handler version leaves new work empty without falling back to a historical resolver`() = runBlocking<Unit> {
        val registry = HandlerRegistry()
        val deliveries = mutableListOf<Int>()
        val publication = JsonPublishMessage(23, 2, false, false, "tenant/events", byteArrayOf(1))
        val admission = ChainContext(null, publication.toMqttPublishMessage())
        fun handler(handlerVersion: Int) = object : DurablePublishHandler {
            override val id = "tenant-audit"
            override val version = handlerVersion
            override suspend fun handle(context: DurablePublishContext) {
                deliveries += version
            }
        }
        registry.registerDurablePublishHandler(handler(1))
        val historical = registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH))
        registry.registerDurablePublishHandler(handler(2))
        val removed = registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH))

        assertTrue(registry.unregisterDurablePublishHandler("tenant-audit", 2))
        assertFalse(registry.unregisterDurablePublishHandler("tenant-audit", 2))
        assertEquals(emptyList<DurablePublishHandlerRef>(),
            registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH)).handlers)
        registry.executeDurablePublishHandlers(DurablePublishContext("historical", "source", publication, historical))
        val failure = runCatching {
            registry.executeDurablePublishHandlers(DurablePublishContext("missing-version", "source", publication, removed))
        }.exceptionOrNull()

        assertEquals(listOf(1), deliveries)
        assertInstanceOf(IllegalStateException::class.java, failure)
    }

    @Test
    fun `each durable handler receives detached publication properties payload and metadata`() = runBlocking<Unit> {
        val registry = HandlerRegistry()
        val observed = mutableListOf<String>()
        val publication = JsonPublishMessage(24, 2, false, false, "tenant/events", "original".toByteArray(),
            JsonArray().add(JsonObject().put("id", 0x26).put("key", "locale").put("val", "en")))
        val admission = ChainContext(null, publication.toMqttPublishMessage())
        admission.setPublicationMetadata(JsonObject().put("tenant", JsonObject().put("id", "tenant-a")))
        registry.registerDurablePublishHandler(object : DurablePublishHandler {
            override val id = "mutator"
            override val version = 1
            override suspend fun handle(context: DurablePublishContext) {
                context.publication.payload[0] = 'x'.code.toByte()
                context.publication.properties!!.getJsonObject(0).put("val", "changed")
                context.publicationMetadata().getJsonObject("tenant").put("id", "changed")
            }
        }, priority = 10)
        registry.registerDurablePublishHandler(object : DurablePublishHandler {
            override val id = "observer"
            override val version = 1
            override suspend fun handle(context: DurablePublishContext) {
                observed += context.publication.payload.decodeToString()
                observed += context.publication.properties!!.getJsonObject(0).getString("val")
                observed += context.publicationMetadata().getJsonObject("tenant").getString("id")
            }
        })
        val extensions = registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH))

        registry.executeDurablePublishHandlers(DurablePublishContext("isolated", "source", publication, extensions))

        assertEquals(listOf("original", "en", "tenant-a"), observed)
        assertEquals("original", publication.payload.decodeToString())
        assertEquals("en", publication.properties!!.getJsonObject(0).getString("val"))
        assertEquals("tenant-a", extensions.metadata().getJsonObject("tenant").getString("id"))
    }

    @Test
    fun `a different handler cannot replace an implementation under an already registered durable version`() = runBlocking<Unit> {
        val registry = HandlerRegistry()
        val deliveries = mutableListOf<String>()
        val publication = JsonPublishMessage(25, 2, false, false, "tenant/events", byteArrayOf(1))
        val admission = ChainContext(null, publication.toMqttPublishMessage())
        fun handler(implementation: String) = object : DurablePublishHandler {
            override val id = "tenant-audit"
            override val version = 1
            override suspend fun handle(context: DurablePublishContext) {
                deliveries += implementation
            }
        }
        registry.registerDurablePublishHandler(handler("original"))
        val registeredVersion = registry.getVersion(MessageType.PUBLISH)
        val accepted = registry.freezePublishExtensions(admission, registeredVersion)

        assertThrows(IllegalArgumentException::class.java) {
            registry.registerDurablePublishHandler(handler("replacement"))
        }
        assertEquals(registeredVersion, registry.getVersion(MessageType.PUBLISH))
        registry.executeDurablePublishHandlers(DurablePublishContext("accepted", "source", publication, accepted))

        assertEquals(listOf("original"), deliveries)
    }

    @ParameterizedTest
    @EnumSource(value = HandlerPosition::class, names = ["BEFORE_LAST", "LAST", "REPLACE_AUTH"])
    fun `admission registration rejects tail positions and an unmarked auth replacement without changing the registry`(
        position: HandlerPosition
    ) {
        val registry = HandlerRegistry()
        val registeredVersion = registry.getVersion(MessageType.PUBLISH)

        assertThrows(IllegalArgumentException::class.java) {
            registry.registerPublishAdmission(TenantAdmissionHandler(), position)
        }

        assertEquals(registeredVersion, registry.getVersion(MessageType.PUBLISH))
        assertEquals(emptyList<HandlerEntry<MqttPublishMessage>>(), registry.getRegisteredHandlers<MqttPublishMessage>(MessageType.PUBLISH))
    }

    @Test
    fun `a missing handler anywhere in a frozen plan prevents every earlier handler effect`() = runBlocking<Unit> {
        val registry = HandlerRegistry()
        val deliveries = mutableListOf<String>()
        fun handler(name: String) = object : DurablePublishHandler {
            override val id = name
            override val version = 1
            override suspend fun handle(context: DurablePublishContext) { deliveries += id }
        }
        registry.registerDurablePublishHandler(handler("first"), priority = 10)
        registry.registerDurablePublishHandler(handler("unloaded"))
        val publication = JsonPublishMessage(26, 2, false, false, "tenant/events", byteArrayOf(1))
        val admission = ChainContext(null, publication.toMqttPublishMessage())
        val accepted = registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH))
        registry.unregisterDurablePublishHandler("unloaded", 1)

        val failure = runCatching {
            registry.executeDurablePublishHandlers(DurablePublishContext("accepted", "source", publication, accepted))
        }.exceptionOrNull()

        assertInstanceOf(IllegalStateException::class.java, failure)
        assertEquals(emptyList<String>(), deliveries)
    }

    @Test
    fun `a registry change after admission was pinned prevents freezing a different handler plan`() {
        val registry = HandlerRegistry()
        registry.registerPublishAdmission(TenantAdmissionHandler(), HandlerPosition.FIRST)
        val pinnedVersion = registry.getVersion(MessageType.PUBLISH)
        val publication = JsonPublishMessage(27, 2, false, false, "tenant/events", byteArrayOf(1))
        val admission = ChainContext(null, publication.toMqttPublishMessage())
        registry.registerDurablePublishHandler(object : DurablePublishHandler {
            override val id = "new-handler"
            override val version = 1
            override suspend fun handle(context: DurablePublishContext) = Unit
        })

        assertThrows(IllegalStateException::class.java) {
            registry.freezePublishExtensions(admission, pinnedVersion)
        }
        assertEquals(listOf(DurablePublishHandlerRef("new-handler", 1)),
            registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH)).handlers)
    }

    @Test
    fun `a marked admission handler can replace auth and contribute metadata before acceptance`() = runBlocking<Unit> {
        val registry = HandlerRegistry()
        registry.registerPublishAdmission(TenantAuthAdmissionHandler(), HandlerPosition.REPLACE_AUTH)
        val publication = JsonPublishMessage(28, 2, false, false, "tenant/events", byteArrayOf(1))
        val admission = ChainContext(null, publication.toMqttPublishMessage())

        HandlerChain(MessageType.PUBLISH, mutableListOf<StepHandler<MqttPublishMessage>>(RejectingAuthHandler()), registry)
            .execute(admission)
        val accepted = registry.freezePublishExtensions(admission, registry.getVersion(MessageType.PUBLISH))

        assertFalse(admission.isTerminated())
        assertEquals("tenant-a", accepted.metadata().getString("tenant"))
    }

    private class RejectingAuthHandler : StepHandler<MqttPublishMessage>(), AuthHandler {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            context.terminate()
        }
    }

    private class TenantAuthAdmissionHandler : StepHandler<MqttPublishMessage>(), AuthHandler {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            context.setPublicationMetadata(JsonObject().put("tenant", "tenant-a"))
            next()
        }
    }

    private class TenantAdmissionHandler : StepHandler<MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
            context.setPublicationMetadata(JsonObject().put("tenant", "tenant-a"))
            next()
        }
    }
}
