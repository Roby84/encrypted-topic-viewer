package org.kafkalytic.plugin

import io.confluent.kafka.serializers.KafkaAvroDeserializer
import org.apache.kafka.common.serialization.Deserializer
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

// AES-GCM con IV in testa al payload. Nessun parametro ha un default.
const val DECRYPT_SECRET = "decrypt.secret"
const val DECRYPT_SECRET_ENCODING = "decrypt.secret.encoding"
const val DECRYPT_KEY_BYTES = "decrypt.key.bytes"
const val DECRYPT_IV_BYTES = "decrypt.iv.bytes"
const val DECRYPT_TAG_BITS = "decrypt.tag.bits"
const val DECRYPT_PAYLOAD_ENCODING = "decrypt.payload.encoding"
const val DECRYPT_PREFIX_BYTES = "decrypt.prefix.bytes"
const val DECRYPT_PREFIX_ACTION = "decrypt.prefix.action"
val PREFIX_ACTIONS = arrayOf("keep", "drop")

val SECRET_ENCODINGS = arrayOf("text", "base64", "hex")
val KEY_SIZES = arrayOf("16", "24", "32")
val TAG_SIZES = arrayOf("96", "104", "112", "120", "128")
val PAYLOAD_ENCODINGS = arrayOf("binary", "base64", "base64url")

class Decryptor(private val key: ByteArray, private val ivBytes: Int, private val tagBits: Int,
                private val payloadEncoding: String, private val prefixBytes: Int, private val keepPrefix: Boolean) {
    /** I primi prefixBytes del valore sono in chiaro: si saltano, e con keepPrefix si rimettono davanti. */
    fun decrypt(value: ByteArray): ByteArray {
        require(value.size > prefixBytes) { "Value is shorter than the clear prefix" }
        val plain = open(value.copyOfRange(prefixBytes, value.size))
        return if (keepPrefix) value.copyOf(prefixBytes) + plain else plain
    }

    private fun open(value: ByteArray): ByteArray {
        val data = when (payloadEncoding) {
            "base64" -> Base64.getMimeDecoder().decode(value)
            "base64url" -> Base64.getUrlDecoder().decode(value)
            else -> value
        }
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, SecretKeySpec(key, "AES"), GCMParameterSpec(tagBits, data, 0, ivBytes))
        return cipher.doFinal(data, ivBytes, data.size - ivBytes)
    }
}

/** Valida i parametri; un secret piu' lungo della chiave viene troncato. */
fun decryptorFrom(configs: Map<String, Any?>): Decryptor {
    fun required(name: String) = (configs[name] as? String)?.takeIf { it.isNotEmpty() }
            ?: throw IllegalArgumentException("Missing parameter: $name")

    fun oneOf(name: String, allowed: Array<String>) = required(name).also {
        require(it in allowed) { "$name must be one of ${allowed.joinToString()}" }
    }

    val keyBytes = oneOf(DECRYPT_KEY_BYTES, KEY_SIZES).toInt()
    val secret = required(DECRYPT_SECRET)
    val bytes = when (oneOf(DECRYPT_SECRET_ENCODING, SECRET_ENCODINGS)) {
        "base64" -> Base64.getDecoder().decode(secret.trim())
        "hex" -> java.util.HexFormat.of().parseHex(secret.trim()) // cifre esadecimali = byte della chiave
        else -> secret.toByteArray(Charsets.UTF_8)
    }
    require(bytes.size >= keyBytes) { "Secret is ${bytes.size} bytes, $keyBytes needed" }
    val ivBytes = required(DECRYPT_IV_BYTES).toIntOrNull()
    require(ivBytes != null && ivBytes > 0) { "$DECRYPT_IV_BYTES must be a positive number" }
    val prefixBytes = required(DECRYPT_PREFIX_BYTES).toIntOrNull()
    require(prefixBytes != null && prefixBytes >= 0) { "$DECRYPT_PREFIX_BYTES must be zero or a positive number" }
    // la scelta ha senso solo se un prefisso c'e'
    val keepPrefix = prefixBytes > 0 && oneOf(DECRYPT_PREFIX_ACTION, PREFIX_ACTIONS) == "keep"
    return Decryptor(bytes.copyOf(keyBytes), ivBytes, oneOf(DECRYPT_TAG_BITS, TAG_SIZES).toInt(),
            oneOf(DECRYPT_PAYLOAD_ENCODING, PAYLOAD_ENCODINGS), prefixBytes, keepPrefix)
}

class DecryptingAvroDeserializer : Deserializer<Any> {
    private val avro = KafkaAvroDeserializer()
    private lateinit var decryptor: Decryptor

    override fun configure(configs: MutableMap<String, *>, isKey: Boolean) {
        decryptor = decryptorFrom(configs)
        avro.configure(configs, isKey)
    }

    override fun deserialize(topic: String, data: ByteArray?): Any? =
            data?.let { avro.deserialize(topic, decryptor.decrypt(it)) }

    override fun close() = avro.close()
}
