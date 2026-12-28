package com.wind.taiyi.support

import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.security.Principal
import java.security.PrivateKey
import java.security.cert.X509Certificate
import java.net.Socket
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.KeyManager
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLEngine
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509ExtendedKeyManager

/** Real, temporary certificate material; clients use the JDK TLS implementation independently of Vert.x. */
class TlsTestCertificates(private val directory: Path) {
    val serverKeyStore: Path = directory.resolve("server.jks")
    private val clientKeyStore: Path = directory.resolve("client.jks")
    private val clientTrustStore: Path = directory.resolve("client-trust.jks")
    private val foreignKeyStore: Path = directory.resolve("foreign.jks")

    init {
        generateKeyStore(serverKeyStore, "server", "CN=localhost",
            listOf("-ext", "SAN=dns:localhost,ip:127.0.0.1", "-ext", "EKU=serverAuth"))
    }

    private fun generateKeyStore(path: Path, alias: String, distinguishedName: String, extensions: List<String>) {
        val keytool = Path.of(System.getProperty("java.home"), "bin", "keytool.exe")
            .takeIf { Files.exists(it) } ?: Path.of(System.getProperty("java.home"), "bin", "keytool")
        val output = directory.resolve("keytool-$alias.log")
        val process = ProcessBuilder(listOf(keytool.toString(), "-genkeypair", "-noprompt",
            "-alias", alias, "-keyalg", "RSA", "-keysize", "2048",
            "-dname", distinguishedName, "-validity", "2",
            "-storetype", "JKS", "-keystore", path.toString(),
            "-storepass", PASSWORD, "-keypass", PASSWORD) + extensions)
            .redirectErrorStream(true).redirectOutput(output.toFile()).start()
        try {
            check(process.waitFor(30, TimeUnit.SECONDS)) { "Temporary certificate generation timed out" }
            check(process.exitValue() == 0) { "Temporary certificate generation failed: ${Files.readString(output)}" }
        } finally {
            if (process.isAlive) {
                process.destroyForcibly()
                check(process.waitFor(5, TimeUnit.SECONDS)) { "Certificate generator did not terminate" }
            }
            process.outputStream.close()
            process.inputStream.close()
            process.errorStream.close()
        }
    }

    fun clientAuthenticationTrustStore(): Path {
        if (!Files.exists(clientTrustStore)) {
            generateKeyStore(clientKeyStore, "client", "CN=trusted-client", listOf("-ext", "EKU=clientAuth"))
            val client = KeyStore.getInstance(clientKeyStore.toFile(), PASSWORD.toCharArray())
            val trust = KeyStore.getInstance("JKS").apply {
                load(null, null)
                setCertificateEntry("client", requireNotNull(client.getCertificate("client")))
            }
            Files.newOutputStream(clientTrustStore).use { trust.store(it, PASSWORD.toCharArray()) }
        }
        return clientTrustStore
    }

    fun certificateOnlyServerStore(): Path {
        val server = KeyStore.getInstance(serverKeyStore.toFile(), PASSWORD.toCharArray())
        val certificates = KeyStore.getInstance("JKS").apply {
            load(null, null)
            setCertificateEntry("server", requireNotNull(server.getCertificate("server")))
        }
        val path = directory.resolve("certificate-only.jks")
        Files.newOutputStream(path).use { certificates.store(it, PASSWORD.toCharArray()) }
        return path
    }

    fun emptyTrustStore(): Path {
        val empty = KeyStore.getInstance("JKS").apply { load(null, null) }
        val path = directory.resolve("empty-trust.jks")
        Files.newOutputStream(path).use { empty.store(it, PASSWORD.toCharArray()) }
        return path
    }

    fun serverStoreAs(type: String): Path {
        val server = KeyStore.getInstance(serverKeyStore.toFile(), PASSWORD.toCharArray())
        val converted = KeyStore.getInstance(type).apply {
            load(null, null)
            setKeyEntry("server", server.getKey("server", PASSWORD.toCharArray()), PASSWORD.toCharArray(),
                server.getCertificateChain("server"))
        }
        val path = directory.resolve("identity-$type.data")
        Files.newOutputStream(path).use { converted.store(it, PASSWORD.toCharArray()) }
        return path
    }

    enum class ClientIdentity { NONE, TRUSTED, FOREIGN, WRONG_KEY }

    class ClientContext(val context: SSLContext, val certificateSelections: AtomicInteger,
                        val certificateChainReads: AtomicInteger)

    fun trustedClientContext(): SSLContext = clientContext().context

    fun clientContext(identity: ClientIdentity = ClientIdentity.NONE, trustServer: Boolean = true): ClientContext {
        val serverStore = KeyStore.getInstance(serverKeyStore.toFile(), PASSWORD.toCharArray())
        val trust = KeyStore.getInstance("JKS").apply {
            load(null, null)
            if (trustServer) setCertificateEntry("server", requireNotNull(serverStore.getCertificate("server")))
        }
        val trustManagers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply {
            init(trust)
        }
        val selections = AtomicInteger()
        val chainReads = AtomicInteger()
        val keyManagers: Array<KeyManager>? = if (identity == ClientIdentity.NONE) null else {
            clientAuthenticationTrustStore()
            if (identity != ClientIdentity.TRUSTED && !Files.exists(foreignKeyStore)) {
                generateKeyStore(foreignKeyStore, "foreign", "CN=foreign-client", listOf("-ext", "EKU=clientAuth"))
            }
            val selectedStore = when (identity) {
                ClientIdentity.FOREIGN -> KeyStore.getInstance(foreignKeyStore.toFile(), PASSWORD.toCharArray())
                ClientIdentity.WRONG_KEY -> {
                    val trusted = KeyStore.getInstance(clientKeyStore.toFile(), PASSWORD.toCharArray())
                    val foreign = KeyStore.getInstance(foreignKeyStore.toFile(), PASSWORD.toCharArray())
                    KeyStore.getInstance("JKS").apply {
                        load(null, null)
                        setKeyEntry("client", foreign.getKey("foreign", PASSWORD.toCharArray()), PASSWORD.toCharArray(),
                            trusted.getCertificateChain("client"))
                    }
                }
                else -> KeyStore.getInstance(clientKeyStore.toFile(), PASSWORD.toCharArray())
            }
            val factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm()).apply {
                init(selectedStore, PASSWORD.toCharArray())
            }
            val delegate = factory.keyManagers.filterIsInstance<X509ExtendedKeyManager>().single()
            val alias = if (identity == ClientIdentity.FOREIGN) "foreign" else "client"
            arrayOf<KeyManager>(FixedClientKeyManager(delegate, alias, selections, chainReads))
        }
        val context = SSLContext.getInstance("TLS").apply { init(keyManagers, trustManagers.trustManagers, null) }
        return ClientContext(context, selections, chainReads)
    }

    /** Always submit the selected real certificate, even when its issuer is absent from CertificateRequest. */
    private class FixedClientKeyManager(
        private val delegate: X509ExtendedKeyManager,
        private val alias: String,
        private val selections: AtomicInteger,
        private val chainReads: AtomicInteger
    ) : X509ExtendedKeyManager() {
        override fun chooseClientAlias(keyTypes: Array<out String>?, issuers: Array<out Principal>?, socket: Socket?): String {
            selections.incrementAndGet()
            return alias
        }

        override fun chooseEngineClientAlias(keyTypes: Array<out String>?, issuers: Array<out Principal>?, engine: SSLEngine?): String {
            selections.incrementAndGet()
            return alias
        }

        override fun getCertificateChain(alias: String?): Array<X509Certificate>? {
            if (alias == this.alias) chainReads.incrementAndGet()
            return delegate.getCertificateChain(alias)
        }

        override fun getPrivateKey(alias: String?): PrivateKey? = delegate.getPrivateKey(alias)
        override fun getClientAliases(keyType: String?, issuers: Array<out Principal>?): Array<String>? =
            delegate.getClientAliases(keyType, issuers)
        override fun getServerAliases(keyType: String?, issuers: Array<out Principal>?): Array<String>? =
            delegate.getServerAliases(keyType, issuers)
        override fun chooseServerAlias(keyType: String?, issuers: Array<out Principal>?, socket: Socket?): String? =
            delegate.chooseServerAlias(keyType, issuers, socket)
        override fun chooseEngineServerAlias(keyType: String?, issuers: Array<out Principal>?, engine: SSLEngine?): String? =
            delegate.chooseEngineServerAlias(keyType, issuers, engine)
    }

    companion object {
        const val PASSWORD = "temporary-tls-test-password"
    }
}
