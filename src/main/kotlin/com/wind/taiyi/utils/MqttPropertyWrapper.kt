package com.wind.taiyi.utils
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttProperties.BinaryProperty
import io.netty.handler.codec.mqtt.MqttProperties.IntegerProperty
import io.netty.handler.codec.mqtt.MqttProperties.StringPair
import io.netty.handler.codec.mqtt.MqttProperties.StringProperty
import io.netty.handler.codec.mqtt.MqttProperties.UserProperty

/**
 * MQTT 属性包装类，增强能力及方便使用
 * 1. 封装废弃的 MqttPropertyType 枚举，隔离废弃依赖
 * 2. 支持空安全、类型安全的属性获取
 * 3. 对外隐藏底层实现细节，便于后续迁移
 */
object MqttPropertyWrapper {

    /**
     * 内部枚举：映射 MQTT 所有属性类型，封装废弃的 MqttPropertyType
     * 作用：隔离废弃依赖，对外提供稳定的属性标识
     */
    enum class MqttPropType(
        // 内部持有废弃枚举的 value，通过构造函数初始化
        private val propertyValue: Int
    ) {
        // 单字节属性
        PAYLOAD_FORMAT_INDICATOR(0x01),
        REQUEST_PROBLEM_INFORMATION(0x17),
        REQUEST_RESPONSE_INFORMATION(0x19),
        MAXIMUM_QOS(0x24),
        RETAIN_AVAILABLE(0x25),
        WILDCARD_SUBSCRIPTION_AVAILABLE(0x28),
        SUBSCRIPTION_IDENTIFIER_AVAILABLE(0x29),
        SHARED_SUBSCRIPTION_AVAILABLE(0x2A),

        // 双字节属性
        SERVER_KEEP_ALIVE(0x13),
        RECEIVE_MAXIMUM(0x21),
        TOPIC_ALIAS_MAXIMUM(0x22),
        TOPIC_ALIAS(0x23),

        // 四字节属性
        PUBLICATION_EXPIRY_INTERVAL(0x02),
        SESSION_EXPIRY_INTERVAL(0x11),
        WILL_DELAY_INTERVAL(0x18),
        MAXIMUM_PACKET_SIZE(0x27),

        // 可变字节整数属性
        SUBSCRIPTION_IDENTIFIER(0x0B),

        // UTF-8字符串属性
        CONTENT_TYPE(0x03),
        RESPONSE_TOPIC(0x08),
        ASSIGNED_CLIENT_IDENTIFIER(0x12),
        AUTHENTICATION_METHOD(0x15),
        RESPONSE_INFORMATION(0x1A),
        SERVER_REFERENCE(0x1C),
        REASON_STRING(0x1F),
        USER_PROPERTY(0x26),

        // 二进制数据属性
        CORRELATION_DATA(0x09),
        AUTHENTICATION_DATA(0x16);

        // 获取属性对应的ID（与废弃枚举的 value 保持一致）
        internal fun getPropertyId(): Int = propertyValue
    }

    /**
     * 获取单值整数类型属性（如：发布过期时间、会话过期时间等）
     * @param propType 内部封装的属性类型（避免直接依赖废弃枚举）
     * @return 属性值（null 表示属性不存在或类型不匹配）
     */
    fun MqttProperties.getSingleIntegerProp(propType: MqttPropType): Int? {
        return this.getProperty(propType.getPropertyId())
          ?.takeIf { it is IntegerProperty }
          ?.let { (it as IntegerProperty).value() }
    }

    /**
     * 获取单值字符串类型属性（如：内容类型、响应主题等）
     * @param propType 内部封装的属性类型
     * @return 属性值（null 表示属性不存在或类型不匹配）
     */
    fun MqttProperties.getSingleStringProp(propType: MqttPropType): String? {
        return this.getProperty(propType.getPropertyId())
          ?.takeIf { it is StringProperty }
          ?.let { (it as StringProperty).value() }
    }

    /**
     * 获取单值二进制类型属性（如：关联数据、认证数据等）
     * @param propType 内部封装的属性类型
     * @return 属性值（null 表示属性不存在或类型不匹配）
     */
    fun MqttProperties.getSingleBinaryProp(propType: MqttPropType): ByteArray? {
        return this.getProperty(propType.getPropertyId())
          ?.takeIf { it is BinaryProperty }
          ?.let { (it as BinaryProperty).value() }
    }

    /**
     * 获取多值的「订阅标识符」属性（MQTT 5.0 支持多个订阅ID）
     * @return 订阅ID列表（空列表表示无此属性）
     */
    fun MqttProperties.getSubscriptionIds(): List<Int> {
        val propertyId = MqttPropType.SUBSCRIPTION_IDENTIFIER.getPropertyId()
        return this.getProperties(propertyId)
          .filterIsInstance<IntegerProperty>()
          .mapNotNull { it.value() } // 容错：过滤极端场景的null值
    }

    /**
     * 获取多值的「用户属性」（键值对形式，支持重复键）
     * @return 用户属性列表（空列表表示无此属性）
     */
    fun MqttProperties.getUserProps(): List<StringPair> {
        val propertyId = MqttPropType.USER_PROPERTY.getPropertyId()
        return this.getProperties(propertyId)
          .filterIsInstance<UserProperty>()
          .mapNotNull { it.value() } // 容错：过滤极端场景的null值
    }

    /**
     * 根据键获取用户属性的所有值（支持重复键场景）
     * @param key 用户属性的键
     * @return 该键对应的所有值（空列表表示无此键）
     */
    fun MqttProperties.getUserPropValues(key: String): List<String> {
        return getUserProps()
          .filter { it.key == key }
          .map { it.value }
    }

    /** 获取「发布过期时间间隔」（单位：秒） */
    fun MqttProperties.getPublicationExpiryInterval(): Int? =
        getSingleIntegerProp(MqttPropType.PUBLICATION_EXPIRY_INTERVAL)

    /** 获取「会话过期时间间隔」（单位：秒） */
    fun MqttProperties.getSessionExpiryInterval(): Int? =
        getSingleIntegerProp(MqttPropType.SESSION_EXPIRY_INTERVAL)

    /** 获取「Will消息延迟发送间隔」（单位：秒） */
    fun MqttProperties.getWillDelayInterval(): Int? =
        getSingleIntegerProp(MqttPropType.WILL_DELAY_INTERVAL)

    /** 获取「最大数据包大小」（单位：字节） */
    fun MqttProperties.getMaximumPacketSize(): Int? =
        getSingleIntegerProp(MqttPropType.MAXIMUM_PACKET_SIZE)

    /** 获取「主题别名」（单位：字节） */
    fun MqttProperties.getTopicAlias(): Int? =
        getSingleIntegerProp(MqttPropType.TOPIC_ALIAS)

    /** 获取「订阅标识符」（单位：字节） */
    fun MqttProperties.getSubscriptionId(): Int? =
        getSingleIntegerProp(MqttPropType.SUBSCRIPTION_IDENTIFIER)

    /** 获取「内容类型」（如：application/json） */
    fun MqttProperties.getContentType(): String? =
        getSingleStringProp(MqttPropType.CONTENT_TYPE)

    /** 获取「响应主题」（用于请求-响应模式） */
    fun MqttProperties.getResponseTopic(): String? =
        getSingleStringProp(MqttPropType.RESPONSE_TOPIC)

    /** 获取「关联数据」（用于匹配请求和响应） */
    fun MqttProperties.getCorrelationData(): ByteArray? =
        getSingleBinaryProp(MqttPropType.CORRELATION_DATA)

    /** 获取「认证方法」（如：password、oauth2） */
    fun MqttProperties.getAuthMethod(): String? =
        getSingleStringProp(MqttPropType.AUTHENTICATION_METHOD)

    /** 获取「认证数据」（二进制形式的认证信息） */
    fun MqttProperties.getAuthData(): ByteArray? =
        getSingleBinaryProp(MqttPropType.AUTHENTICATION_DATA)

    /**
     * 设置单值整数类型属性（先清除同 ID 旧值，避免线缆重复）
     * @param propType 属性类型
     * @param value 属性值
     */
    fun MqttProperties.setSingleIntegerProp(propType: MqttPropType, value: Int) {
        clearProperty(propType)
        this.add(IntegerProperty(propType.getPropertyId(), value))
    }

    /**
     * 设置单值字符串类型属性（先清除同 ID 旧值，避免线缆重复）
     * @param propType 属性类型
     * @param value 属性值
     */
    fun MqttProperties.setSingleStringProp(propType: MqttPropType, value: String) {
        clearProperty(propType)
        this.add(StringProperty(propType.getPropertyId(), value))
    }

    /**
     * 设置单值二进制类型属性（先清除同 ID 旧值，避免线缆重复）
     * @param propType 属性类型
     * @param value 属性值
     */
    fun MqttProperties.setSingleBinaryProp(propType: MqttPropType, value: ByteArray) {
        clearProperty(propType)
        this.add(BinaryProperty(propType.getPropertyId(), value))
    }

    /**
     * 添加用户属性（支持重复键）
     * @param key 属性键
     * @param value 属性值
     */
    fun MqttProperties.addUserProp(key: String, value: String) {
        this.add(UserProperty(key, value))
    }

    /**
     * 添加订阅标识符（支持多个）
     * @param subscriptionId 订阅标识符值
     */
    fun MqttProperties.addSubscriptionIdentifier(subscriptionId: Int) {
        this.add(IntegerProperty(MqttPropType.SUBSCRIPTION_IDENTIFIER.getPropertyId(), subscriptionId))
    }

    /**
     * 设置多个订阅标识符
     * @param subscriptionIds 订阅标识符列表
     */
    fun MqttProperties.setSubscriptionIdentifiers(subscriptionIds: List<Int>) {
        // 先清除现有的订阅标识符
        clearSubscriptionIdentifiers()
        // 添加新的订阅标识符
        subscriptionIds.forEach { subscriptionId ->
            addSubscriptionIdentifier(subscriptionId)
        }
    }


    /** 设置「最大数据包大小」 */
    fun MqttProperties.setMaximumPacketSize(size: Int) =
        setSingleIntegerProp(MqttPropType.MAXIMUM_PACKET_SIZE, size)

    /** 设置「主题别名最大值」 */
    fun MqttProperties.setTopicAliasMaximum(max: Int) =
        setSingleIntegerProp(MqttPropType.TOPIC_ALIAS_MAXIMUM, max)

    /** 设置「接收最大值」 */
    fun MqttProperties.setReceiveMaximum(max: Int) =
        setSingleIntegerProp(MqttPropType.RECEIVE_MAXIMUM, max)

    /** 设置「服务端保持连接」 */
    fun MqttProperties.setServerKeepAlive(keepAlive: Int) =
        setSingleIntegerProp(MqttPropType.SERVER_KEEP_ALIVE, keepAlive)

    /** 设置「分配的客户端标识符」 */
    fun MqttProperties.setAssignedClientIdentifier(clientId: String) =
        setSingleStringProp(MqttPropType.ASSIGNED_CLIENT_IDENTIFIER, clientId)

    /** 设置「响应信息」 */
    fun MqttProperties.setResponseInformation(info: String) =
        setSingleStringProp(MqttPropType.RESPONSE_INFORMATION, info)

    /** 设置「服务端参考」 */
    fun MqttProperties.setServerReference(reference: String) =
        setSingleStringProp(MqttPropType.SERVER_REFERENCE, reference)

    /** 设置「原因字符串」 */
    fun MqttProperties.setReasonString(reason: String) =
        setSingleStringProp(MqttPropType.REASON_STRING, reason)

    /**
     * 清除指定类型的所有属性
     * @param propType 要清除的属性类型
     */
    fun MqttProperties.clearProperty(propType: MqttPropType) {
        val propertyId = propType.getPropertyId()
        val iterator = this.listAll().iterator()
        while (iterator.hasNext()) {
            val property = iterator.next()
            if (property.propertyId() == propertyId) {
                iterator.remove()
            }
        }
    }

    /**
     * 清除所有订阅标识符
     */
    fun MqttProperties.clearSubscriptionIdentifiers() {
        clearProperty(MqttPropType.SUBSCRIPTION_IDENTIFIER)
    }

    /**
     * 清除所有用户属性
     */
    fun MqttProperties.clearUserProperties() {
        clearProperty(MqttPropType.USER_PROPERTY)
    }

    /**
     * 清除指定键的用户属性
     * @param key 要清除的用户属性键
     */
    fun MqttProperties.clearUserProperty(key: String) {
        val propertyId = MqttPropType.USER_PROPERTY.getPropertyId()
        val iterator = this.listAll().iterator()
        while (iterator.hasNext()) {
            val property = iterator.next()
            if (property.propertyId() == propertyId && property is UserProperty) {
                val userProp = property.value()
                if (userProp?.key == key) {
                    iterator.remove()
                }
            }
        }
    }

    /**
     * 清除所有属性
     */
    fun MqttProperties.clearAll() {
        this.listAll().clear()
    }

    /**
     * 复制 MqttProperties 对象
     * @return 新的 MqttProperties 实例，包含所有原始属性
     */
    fun MqttProperties.copy(): MqttProperties = copy(excludedPropertyId = null)

    internal fun MqttProperties.withoutTopicAlias(): MqttProperties {
        val aliasId = MqttPropType.TOPIC_ALIAS.getPropertyId()
        return if (getProperty(aliasId) == null) this else copy(excludedPropertyId = aliasId)
    }

    internal fun MqttProperties.copyWithoutSubscriptionIdentifiers(): MqttProperties =
        copy(excludedPropertyId = MqttPropType.SUBSCRIPTION_IDENTIFIER.getPropertyId())

    private fun MqttProperties.copy(excludedPropertyId: Int?): MqttProperties {
        val newProperties = MqttProperties()

        // 遍历所有属性并复制
        this.listAll().forEach { property ->
            if (property.propertyId() == excludedPropertyId) return@forEach
            when (property) {
                is IntegerProperty -> {
                    newProperties.add(IntegerProperty(property.propertyId(), property.value()))
                }
                is StringProperty -> {
                    newProperties.add(StringProperty(property.propertyId(), property.value()))
                }
                is BinaryProperty -> {
                    newProperties.add(BinaryProperty(property.propertyId(), property.value().clone()))
                }
                is UserProperty -> {
                    val userProp = property.value()
                    newProperties.add(UserProperty(userProp.key, userProp.value))
                }
                else -> {
                    // 处理其他类型的属性
                    newProperties.add(property)
                }
            }
        }

        return newProperties
    }

    /**
     * 复制指定类型的属性
     * @param propertyTypes 要复制的属性类型列表
     * @return 包含指定属性的新 MqttProperties 实例
     */
    fun MqttProperties.copyProperties(vararg propertyTypes: MqttPropType): MqttProperties {
        val newProperties = MqttProperties()
        val targetIds = propertyTypes.map { it.getPropertyId() }.toSet()

        this.listAll().forEach { property ->
            if (property.propertyId() in targetIds) {
                when (property) {
                    is IntegerProperty -> {
                        newProperties.add(IntegerProperty(property.propertyId(), property.value()))
                    }
                    is StringProperty -> {
                        newProperties.add(StringProperty(property.propertyId(), property.value()))
                    }
                    is BinaryProperty -> {
                        newProperties.add(BinaryProperty(property.propertyId(), property.value().clone()))
                    }
                    is UserProperty -> {
                        val userProp = property.value()
                        newProperties.add(UserProperty(userProp.key, userProp.value))
                    }
                }
            }
        }

        return newProperties
    }

    /**
     * 合并两个 MqttProperties 对象
     * @param other 要合并的另一个 MqttProperties
     * @param overwrite 是否覆盖重复的属性
     * @return 合并后的新 MqttProperties 实例
     */
    fun MqttProperties.merge(other: MqttProperties, overwrite: Boolean = true): MqttProperties {
        val newProperties = this.copy()

        other.listAll().forEach { property ->
            val propertyId = property.propertyId()

            if (overwrite || !newProperties.listAll().any { it.propertyId() == propertyId }) {
                // 如果允许覆盖或者属性不存在，则添加
                when (property) {
                    is IntegerProperty -> {
                        // 先移除同类型的旧属性
                        if (overwrite) {
                            newProperties.listAll().removeIf { it.propertyId() == propertyId }
                        }
                        newProperties.add(IntegerProperty(propertyId, property.value()))
                    }
                    is StringProperty -> {
                        if (overwrite) {
                            newProperties.listAll().removeIf { it.propertyId() == propertyId }
                        }
                        newProperties.add(StringProperty(propertyId, property.value()))
                    }
                    is BinaryProperty -> {
                        if (overwrite) {
                            newProperties.listAll().removeIf { it.propertyId() == propertyId }
                        }
                        newProperties.add(BinaryProperty(propertyId, property.value().clone()))
                    }
                    is UserProperty -> {
                        val userProp = property.value()
                        newProperties.add(UserProperty(userProp.key, userProp.value))
                    }
                }
            }
        }

        return newProperties
    }
}
