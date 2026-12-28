package com.wind.taiyi.config

import java.util.Locale

/** Only an explicit development profile relaxes the broker's startup security policy. */
internal object RuntimeProfile {
    fun current(): String {
        val configured = System.getProperty("environment") ?: return "production"
        check(configured.isNotBlank()) { "environment must not be empty or blank" }
        return when (configured.trim().lowercase(Locale.ROOT)) {
            "development" -> "development"
            "production" -> "production"
            else -> configured
        }
    }
}
