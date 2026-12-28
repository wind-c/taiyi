package com.wind.taiyi.codec

import com.wind.taiyi.utils.MqttPropertyWrapper.MqttPropType
import io.netty.handler.codec.mqtt.MqttProperties
import io.vertx.core.buffer.Buffer

/**
 * MQTT Properties 编解码器
 * 改编自 Netty MqttEncoder/MqttDecoder,针对高频场景优化
 */
object MqttPropertiesCodec {
    private const val MAX_WIRE_PROPERTIES = 100_000

    /** Length of this codec's four-byte prefix and MQTT property bytes. */
    internal fun encodedSize(properties: MqttProperties): Long {
        val count = properties.listAll().sumOf { property ->
            if (property is MqttProperties.UserProperties) property.value().size.toLong() else 1L
        }
        require(count <= MAX_WIRE_PROPERTIES) { "Cluster publication exceeds the MQTT property count limit" }
        return Int.SIZE_BYTES + wirePropertyBytes(properties)
    }

    private enum class PropertyHandler {
        SINGLE_BYTE,
        TWO_BYTES,
        FOUR_BYTES,
        VARIABLE_LENGTH_INT,
        STRING,
        BINARY,
        USER_PROPERTY
    }

    // Property ID 到处理器类型的映射 (O(1) 查找)
    private val PROPERTY_HANDLER_MAP: Map<Int, PropertyHandler> = buildMap {
        // 单字节属性
        listOf(
            MqttPropType.PAYLOAD_FORMAT_INDICATOR,
            MqttPropType.REQUEST_PROBLEM_INFORMATION,
            MqttPropType.REQUEST_RESPONSE_INFORMATION,
            MqttPropType.MAXIMUM_QOS,
            MqttPropType.RETAIN_AVAILABLE,
            MqttPropType.WILDCARD_SUBSCRIPTION_AVAILABLE,
            MqttPropType.SUBSCRIPTION_IDENTIFIER_AVAILABLE,
            MqttPropType.SHARED_SUBSCRIPTION_AVAILABLE
        ).forEach { put(it.getPropertyId(), PropertyHandler.SINGLE_BYTE) }

        // 双字节属性
        listOf(
            MqttPropType.SERVER_KEEP_ALIVE,
            MqttPropType.RECEIVE_MAXIMUM,
            MqttPropType.TOPIC_ALIAS_MAXIMUM,
            MqttPropType.TOPIC_ALIAS
        ).forEach { put(it.getPropertyId(), PropertyHandler.TWO_BYTES) }

        // 四字节属性
        listOf(
            MqttPropType.PUBLICATION_EXPIRY_INTERVAL,
            MqttPropType.SESSION_EXPIRY_INTERVAL,
            MqttPropType.WILL_DELAY_INTERVAL,
            MqttPropType.MAXIMUM_PACKET_SIZE
        ).forEach { put(it.getPropertyId(), PropertyHandler.FOUR_BYTES) }

        // 可变长度整数属性
        put(MqttPropType.SUBSCRIPTION_IDENTIFIER.getPropertyId(), PropertyHandler.VARIABLE_LENGTH_INT)

        // 字符串属性
        listOf(
            MqttPropType.CONTENT_TYPE,
            MqttPropType.RESPONSE_TOPIC,
            MqttPropType.ASSIGNED_CLIENT_IDENTIFIER,
            MqttPropType.AUTHENTICATION_METHOD,
            MqttPropType.RESPONSE_INFORMATION,
            MqttPropType.SERVER_REFERENCE,
            MqttPropType.REASON_STRING
        ).forEach { put(it.getPropertyId(), PropertyHandler.STRING) }

        // 二进制属性
        listOf(
            MqttPropType.CORRELATION_DATA,
            MqttPropType.AUTHENTICATION_DATA
        ).forEach { put(it.getPropertyId(), PropertyHandler.BINARY) }

        // 用户属性
        put(MqttPropType.USER_PROPERTY.getPropertyId(), PropertyHandler.USER_PROPERTY)
    }

    private val MULTI_VALUE_PROPERTY_IDS: Set<Int> = setOf(
        MqttPropType.SUBSCRIPTION_IDENTIFIER.getPropertyId(),
        MqttPropType.USER_PROPERTY.getPropertyId()
    )

    /**
     * 将 MqttProperties 编码为 Buffer
     */
    fun encode(properties: MqttProperties): Buffer {
        val propertyCount = properties.listAll().size

        // 智能预分配容量
        val estimatedSize = when {
            propertyCount == 0 -> 1
            propertyCount <= 3 -> 64
            propertyCount <= 10 -> 256
            else -> wirePropertyBytes(properties).toInt() + 24
        }

        val propertiesBuf = Buffer.buffer(estimatedSize)

        // 占位符,稍后回填长度encodeVariableLengthInt
        val startPos = propertiesBuf.length()
        propertiesBuf.appendInt(0)

        // 编码每个 property
        for (property in properties.listAll()) {
            encodeProperty(propertiesBuf, property)
        }

        // 回填实际长度
        val actualLength = propertiesBuf.length() - startPos - 4
        propertiesBuf.setInt(startPos, actualLength)

        return propertiesBuf
    }

    /**
     * 编码单个 property
     */
    private fun encodeProperty(buffer: Buffer, property: MqttProperties.MqttProperty<*>) {
        val propertyId = property.propertyId()
        val handler = PROPERTY_HANDLER_MAP[propertyId]
            ?: throw IllegalArgumentException("Unknown property type: $propertyId")

        when (handler) {
            PropertyHandler.SINGLE_BYTE -> {
                buffer.appendByte(propertyId.toByte())
                val value = (property as MqttProperties.IntegerProperty).value().toByte()
                buffer.appendByte(value)
            }

            PropertyHandler.TWO_BYTES -> {
                buffer.appendByte(propertyId.toByte())
                val value = (property as MqttProperties.IntegerProperty).value()
                buffer.appendShort(value.toShort())
            }

            PropertyHandler.FOUR_BYTES -> {
                buffer.appendByte(propertyId.toByte())
                val value = (property as MqttProperties.IntegerProperty).value()
                buffer.appendInt(value)
            }

            PropertyHandler.VARIABLE_LENGTH_INT -> {
                buffer.appendByte(propertyId.toByte())
                val value = (property as MqttProperties.IntegerProperty).value()
                val vbiBytes = encodeVariableLengthInt(value)
                buffer.appendBytes(vbiBytes)
            }

            PropertyHandler.STRING -> {
                buffer.appendByte(propertyId.toByte())
                val value = (property as MqttProperties.StringProperty).value()
                writeUTF8String(buffer, value)
            }

            PropertyHandler.BINARY -> {
                buffer.appendByte(propertyId.toByte())
                val value = (property as MqttProperties.BinaryProperty).value()
                require(value.size <= 65535) { "MQTT binary property exceeds its unsigned short length" }
                buffer.appendShort(value.size.toShort())
                buffer.appendBytes(value)
            }

            PropertyHandler.USER_PROPERTY -> {
                when (property) {
                    is MqttProperties.UserProperties -> {
                        // 处理多个用户属性 (Netty 自动合并后的结果)
                        for (kv in property.value()) {
                            buffer.appendByte(propertyId.toByte())
                            writeUTF8String(buffer, kv.key)
                            writeUTF8String(buffer, kv.value)
                        }
                    }
                    is MqttProperties.UserProperty -> {
                        // 处理单个用户属性 (理论上不会出现,但为了兼容性保留)
                        buffer.appendByte(propertyId.toByte())
                        writeUTF8String(buffer, property.value().key)
                        writeUTF8String(buffer, property.value().value)
                    }
                    else -> throw IllegalArgumentException("Unknown user property type")
                }
            }
        }
    }

    /**
     * 从 Buffer 解码 MqttProperties
     */
    fun decode(buffer: Buffer, startPosition: Int): Pair<MqttProperties, Int> {
        require(startPosition >= 0 && startPosition + 4 <= buffer.length()) {
            "Truncated MQTT properties header at position $startPosition (buffer length=${buffer.length()})"
        }
        var position = startPosition

        // 读取 properties 总长度
        val propertiesLength = buffer.getInt(position)
        require(propertiesLength >= 0 && propertiesLength <= buffer.length() - (position + 4)) {
            "Invalid MQTT properties length: $propertiesLength (remaining=${buffer.length() - (position + 4)})"
        }
        var consumedBytes = 4
        position += 4

        val decodedProperties = MqttProperties()
        val endPosition = position + propertiesLength
        var propertyCount = 0
        val seenSingleValueIds = HashSet<Int>()

        // 循环读取每个 property
        while (position < endPosition) {
            require(propertyCount++ < MAX_WIRE_PROPERTIES) { "Cluster publication exceeds the MQTT property count limit" }
            val propertyIdResult = decodeVariableByteInteger(buffer, position, endPosition)
            val propertyId = propertyIdResult.first
            consumedBytes += propertyIdResult.second
            position += propertyIdResult.second

            val handler = PROPERTY_HANDLER_MAP[propertyId]
                ?: throw IllegalArgumentException("Unknown property type: $propertyId")
            if (propertyId !in MULTI_VALUE_PROPERTY_IDS) {
                require(seenSingleValueIds.add(propertyId)) {
                    "Duplicate MQTT single-value property: $propertyId"
                }
            }

            when (handler) {
                PropertyHandler.SINGLE_BYTE -> {
                    require(position + 1 <= endPosition) { "Truncated single-byte MQTT property: $propertyId" }
                    val value = buffer.getByte(position).toInt() and 0xFF
                    position += 1
                    consumedBytes += 1
                    decodedProperties.add(MqttProperties.IntegerProperty(propertyId, value))
                }

                PropertyHandler.TWO_BYTES -> {
                    require(position + 2 <= endPosition) { "Truncated two-byte MQTT property: $propertyId" }
                    val value = decodeMsbLsb(buffer, position)
                    position += 2
                    consumedBytes += 2
                    decodedProperties.add(MqttProperties.IntegerProperty(propertyId, value))
                }

                PropertyHandler.FOUR_BYTES -> {
                    require(position + 4 <= endPosition) { "Truncated four-byte MQTT property: $propertyId" }
                    val value = buffer.getInt(position)
                    position += 4
                    consumedBytes += 4
                    decodedProperties.add(MqttProperties.IntegerProperty(propertyId, value))
                }

                PropertyHandler.VARIABLE_LENGTH_INT -> {
                    val vbiResult = decodeVariableByteInteger(buffer, position, endPosition)
                    val value = vbiResult.first
                    consumedBytes += vbiResult.second
                    position += vbiResult.second
                    decodedProperties.add(MqttProperties.IntegerProperty(propertyId, value))
                }

                PropertyHandler.STRING -> {
                    val stringResult = decodeString(buffer, position, endPosition)
                    val value = stringResult.first
                    consumedBytes += stringResult.second
                    position += stringResult.second
                    decodedProperties.add(MqttProperties.StringProperty(propertyId, value))
                }

                PropertyHandler.BINARY -> {
                    val binaryResult = decodeByteArray(buffer, position, endPosition)
                    val value = binaryResult.first
                    consumedBytes += binaryResult.second
                    position += binaryResult.second
                    decodedProperties.add(MqttProperties.BinaryProperty(propertyId, value))
                }

                PropertyHandler.USER_PROPERTY -> {
                    val keyResult = decodeString(buffer, position, endPosition)
                    val key = keyResult.first
                    consumedBytes += keyResult.second
                    position += keyResult.second

                    val valueResult = decodeString(buffer, position, endPosition)
                    val value = valueResult.first
                    consumedBytes += valueResult.second
                    position += valueResult.second

                    decodedProperties.add(MqttProperties.UserProperty(key, value))
                }
            }
        }

        return Pair(decodedProperties, consumedBytes)
    }

    /** MQTT 5 PUBLISH bytes, including both variable-byte length fields. */
    internal fun publishPacketSize(topic: String, hasPacketId: Boolean, payloadBytes: Int, properties: MqttProperties?): Long {
        val propertyBytes = properties?.let(::wirePropertyBytes) ?: 0L
        val remaining = utf8FieldBytes(topic) + (if (hasPacketId) 2 else 0) +
            getVariableLengthIntSize(propertyBytes) + propertyBytes + payloadBytes
        return packetSize(remaining)
    }

    internal fun connAckPacketSize(properties: MqttProperties): Long {
        val propertyBytes = wirePropertyBytes(properties)
        return packetSize(2L + getVariableLengthIntSize(propertyBytes) + propertyBytes)
    }

    // SUBACK and UNSUBACK both have a two-byte ID and one required code per filter.
    internal fun minimumSubscriptionAckPacketSize(filterCount: Int): Long = packetSize(3L + filterCount)

    private fun packetSize(remaining: Long): Long = 1 + getVariableLengthIntSize(remaining) + remaining

    private fun wirePropertyBytes(properties: MqttProperties): Long {
        var size = 0L
        for (property in properties.listAll()) {
            val propertyId = property.propertyId()
            val handler = requireNotNull(PROPERTY_HANDLER_MAP[propertyId]) { "Unknown property type: $propertyId" }

            size += when (handler) {
                PropertyHandler.SINGLE_BYTE -> 2L
                PropertyHandler.TWO_BYTES -> 3L
                PropertyHandler.FOUR_BYTES -> 5L
                PropertyHandler.VARIABLE_LENGTH_INT -> {
                    val value = (property as MqttProperties.IntegerProperty).value().toLong()
                    1L + getVariableLengthIntSize(value)
                }
                PropertyHandler.STRING -> 1 + utf8FieldBytes((property as MqttProperties.StringProperty).value())
                PropertyHandler.BINARY -> 3L + (property as MqttProperties.BinaryProperty).value().size
                PropertyHandler.USER_PROPERTY -> when (property) {
                    is MqttProperties.UserProperties -> property.value().sumOf(::userPropertyBytes)
                    is MqttProperties.UserProperty -> userPropertyBytes(property.value())
                    else -> throw IllegalArgumentException("Unknown user property type")
                }
            }
        }
        return size
    }

    private fun userPropertyBytes(pair: MqttProperties.StringPair): Long =
        1 + utf8FieldBytes(pair.key) + utf8FieldBytes(pair.value)

    private fun utf8FieldBytes(value: String): Long = 2L + utf8Length(value)

    /**
     * 编码 Variable Byte Integer
     */
    private fun encodeVariableLengthInt(num: Int): ByteArray {
        require(num in 0..268435455) { "Invalid MQTT Variable Byte Integer" }
        if (num < 128) {
            return byteArrayOf(num.toByte())
        }

        val bytes = mutableListOf<Byte>()
        var value = num
        do {
            var digit = value and 0x7F
            value = value ushr 7
            if (value > 0) {
                digit = digit or 0x80
            }
            bytes.add(digit.toByte())
        } while (value > 0)

        return bytes.toByteArray()
    }

    /**
     * 解码 Variable Byte Integer
     */
    private fun decodeVariableByteInteger(buffer: Buffer, startPosition: Int, endPosition: Int): Pair<Int, Int> {
        var value = 0
        var multiplier = 1
        var position = startPosition

        for (i in 0 until 4) {
            require(position < endPosition) { "Truncated MQTT Variable Byte Integer at position $position" }
            val digit = buffer.getByte(position).toInt() and 0xFF
            position += 1
            value += (digit and 0x7F) * multiplier

            if ((digit and 0x80) == 0) {
              return Pair(value, position - startPosition)
            }
            multiplier *= 128
        }

        throw IllegalArgumentException("MQTT protocol limits Variable Byte Integer to 4 bytes")
    }

    /**
     * 获取 Variable Byte Integer 的字节数
     */
    private fun getVariableLengthIntSize(num: Long): Int {
        return when {
            num < 128 -> 1
            num < 16_384 -> 2
            num < 2_097_152 -> 3
            else -> 4
        }
    }

    /**
     * 写入 UTF-8 字符串 (带长度前缀)
     */
    private fun writeUTF8String(buffer: Buffer, s: String) {
        val bytes = s.toByteArray(Charsets.UTF_8)
        require(bytes.size <= 65535) { "MQTT string property exceeds its unsigned short length" }
        buffer.appendShort(bytes.size.toShort())
        buffer.appendBytes(bytes)
    }

    /**
     * 解码 MSB/LSB 格式的双字节整数
     */
    private fun decodeMsbLsb(buffer: Buffer, position: Int): Int {
        val msb = buffer.getByte(position).toInt() and 0xFF
        val lsb = buffer.getByte(position + 1).toInt() and 0xFF
        return (msb shl 8) or lsb
    }

    /**
     * 解码字符串 (带长度前缀)
     */
    private fun decodeString(buffer: Buffer, startPosition: Int, endPosition: Int): Pair<String, Int> {
        require(startPosition + 2 <= endPosition) { "Truncated MQTT string length at position $startPosition" }
        val size = decodeMsbLsb(buffer, startPosition)
        require(size in 0..65535 && startPosition + 2 + size <= endPosition) {
            "Invalid or truncated MQTT string length: $size"
        }
        val stringBytes = buffer.getBytes(startPosition + 2, startPosition + 2 + size)
        val s = String(stringBytes, Charsets.UTF_8)
        return Pair(s, 2 + size)
    }

    /**
     * 解码字节数组 (带长度前缀)
     */
    private fun decodeByteArray(buffer: Buffer, startPosition: Int, endPosition: Int): Pair<ByteArray, Int> {
        require(startPosition + 2 <= endPosition) { "Truncated MQTT binary length at position $startPosition" }
        val size = decodeMsbLsb(buffer, startPosition)
        require(size in 0..65535 && startPosition + 2 + size <= endPosition) {
            "Invalid or truncated MQTT binary length: $size"
        }
        val bytes = buffer.getBytes(startPosition + 2, startPosition + 2 + size)
        return Pair(bytes, size + 2)
    }
}
