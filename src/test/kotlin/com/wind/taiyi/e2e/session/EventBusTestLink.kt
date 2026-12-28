package com.wind.taiyi.e2e.session

import java.io.IOException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** A loopback-only TCP link for interrupting a broker-to-broker connection in process tests. */
internal class EventBusTestLink(targetPort: Int) : AutoCloseable {
    private val target = InetSocketAddress("127.0.0.1", targetPort)
    private val listener = ServerSocket().apply { bind(InetSocketAddress("127.0.0.1", 0)) }
    private val lock = Any()
    private val connections = mutableSetOf<Connection>()
    private var connected = true
    private var refused = 0
    private val workers = Executors.newVirtualThreadPerTaskExecutor()
    private val accepting = workers.submit { acceptConnections() }

    val port: Int get() = listener.localPort
    val refusedConnections: Int get() = synchronized(lock) { refused }

    fun disconnect(): Int = synchronized(lock) {
        val interrupted = connections.size
        connected = false
        closeConnections()
        interrupted
    }

    fun reconnect() = synchronized(lock) {
        check(!listener.isClosed) { "The EventBus test link is closed" }
        connected = true
    }

    private fun acceptConnections() {
        while (!listener.isClosed) {
            val inbound = try {
                listener.accept()
            } catch (failure: SocketException) {
                if (listener.isClosed) return
                throw failure
            }
            synchronized(lock) {
                when {
                    listener.isClosed -> inbound.close()
                    !connected -> {
                        refused++
                        inbound.use { it.setSoLinger(true, 0) }
                    }
                    else -> {
                        val connection = Connection(inbound, Socket())
                        connections.add(connection)
                        workers.execute { connect(connection) }
                    }
                }
            }
        }
    }

    private fun connect(connection: Connection) {
        try {
            connection.outbound.connect(target, 5_000)
            synchronized(lock) {
                if (connection !in connections) return
                workers.execute { forward(connection.outbound, connection.inbound, connection) }
            }
            forward(connection.inbound, connection.outbound, connection)
        } catch (_: IOException) {
            closeConnection(connection)
        }
    }

    private fun forward(source: Socket, destination: Socket, connection: Connection) {
        try {
            source.getInputStream().transferTo(destination.getOutputStream())
        } catch (_: IOException) {
            // Closing either endpoint interrupts the forwarding tasks.
        } finally {
            closeConnection(connection)
        }
    }

    private fun closeConnection(connection: Connection) = synchronized(lock) {
        if (connections.remove(connection)) connection.close()
    }

    private fun closeConnections() {
        connections.forEach(Connection::close)
        connections.clear()
    }

    override fun close() {
        try {
            synchronized(lock) {
                listener.close()
                closeConnections()
            }
        } finally {
            workers.shutdown()
            check(workers.awaitTermination(10, TimeUnit.SECONDS)) { "EventBus test link workers did not finish" }
        }
        accepting.get()
    }

    private class Connection(val inbound: Socket, val outbound: Socket) : AutoCloseable {
        override fun close() {
            try {
                inbound.close()
            } finally {
                outbound.close()
            }
        }
    }
}
