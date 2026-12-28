package com.wind.taiyi.utils

import com.wind.taiyi.config.SslConfig
import io.vertx.core.http.ClientAuth
import io.vertx.core.net.KeyCertOptions
import io.vertx.core.net.TrustOptions
import io.vertx.core.net.NetServerOptions
import java.io.File
import java.security.KeyStore
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory

internal suspend fun NetServerOptions.configureTls(config: SslConfig) {
    if (!config.enabled) return

    val authentication = ClientAuth.valueOf(config.clientAuth)
    require(authentication == ClientAuth.NONE || config.trustStore.isNotBlank()) {
        "TLS client authentication requires an explicit trustStore"
    }
    awaitStorageOperation {
        if (config.enabledProtocols.isNotEmpty() || config.enabledCipherSuites.isNotEmpty()) {
            val supported = SSLContext.getInstance("TLS").apply { init(null, null, null) }.supportedSSLParameters
            require(config.enabledProtocols.all { it in supported.protocols }) { "Unsupported TLS protocol" }
            require(config.enabledCipherSuites.all { it in supported.cipherSuites }) { "Unsupported TLS cipher suite" }
        }
        val password = config.keyStorePassword.toCharArray()
        try {
            val store = KeyStore.getInstance(File(config.keyStore), password)
            require(store.aliases().asSequence().any { store.entryInstanceOf(it, KeyStore.PrivateKeyEntry::class.java) }) {
                "TLS keyStore must contain a server private key and certificate chain"
            }
            val factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
            factory.init(store, password)
            setKeyCertOptions(KeyCertOptions.wrap(factory))
        } finally {
            password.fill('\u0000')
        }
        if (config.trustStore.isNotBlank()) {
            val trustPassword = config.trustStorePassword.toCharArray()
            try {
                val store = KeyStore.getInstance(File(config.trustStore), trustPassword)
                require(store.aliases().asSequence().any { store.getCertificate(it) != null }) {
                    "TLS trustStore must contain a trusted certificate"
                }
                val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
                factory.init(store)
                setTrustOptions(TrustOptions.wrap(factory))
            } finally {
                trustPassword.fill('\u0000')
            }
        }
        setClientAuth(authentication)
        if (config.enabledProtocols.isNotEmpty()) {
            setEnabledSecureTransportProtocols(config.enabledProtocols.toSet())
        }
        config.enabledCipherSuites.forEach { addEnabledCipherSuite(it) }
    }
    isSsl = true
}
