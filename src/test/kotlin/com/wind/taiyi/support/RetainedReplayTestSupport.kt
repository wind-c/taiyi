package com.wind.taiyi.support

import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedMessageStorage

internal fun RetainedMessageStorage.collectRetainedPages(topicPattern: String): Map<String, RetainedMessage> = buildMap {
    var afterTopic: String? = null
    do {
        val page = readRetainedPage(topicPattern, afterTopic, maxCandidates = 16)
        page.messages.forEach { retained -> put(retained.message.topicName(), retained) }
        afterTopic = page.nextTopic
    } while (afterTopic != null)
}
