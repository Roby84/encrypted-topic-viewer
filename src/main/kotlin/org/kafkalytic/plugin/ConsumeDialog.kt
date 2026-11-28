package org.kafkalytic.plugin

import io.confluent.kafka.serializers.KafkaAvroDeserializer
import com.intellij.openapi.diagnostic.Logger
import com.intellij.openapi.ui.ComboBox
import com.intellij.openapi.ui.DialogWrapper
import com.intellij.openapi.ui.ValidationInfo
import org.apache.kafka.common.serialization.*
import java.awt.Color
import java.awt.Dimension
import java.awt.GridLayout
import javax.swing.*
import javax.swing.event.ChangeEvent
import javax.swing.event.ChangeListener


class ConsumeDialog(topic: String, val config: KafkaStateComponent) : DialogWrapper(false), ChangeListener {
    private val LOG = Logger.getInstance(this::class.java)

    private lateinit var waitFor: JTextField
    private lateinit var polls: JTextField
    private lateinit var decrement: JTextField
    private lateinit var partition: JTextField
    private lateinit var offset: JTextField
    private lateinit var keyDeserializer: JComboBox<String>
    private lateinit var valueDeserializer: JComboBox<String>
    private lateinit var schemaRegistryUrl: JTextField
    private lateinit var secret: JPasswordField
    private lateinit var secretEncoding: JComboBox<String>
    private lateinit var keyBytes: JComboBox<String>
    private lateinit var ivBytes: JTextField
    private lateinit var tagBits: JComboBox<String>
    private lateinit var payloadEncoding: JComboBox<String>
    private lateinit var prefixBytes: JTextField
    private lateinit var prefixAction: JComboBox<String>
    private lateinit var radios: List<JRadioButton>
    private lateinit var printOptionsPanel: PrintOptionsPanel
    override fun stateChanged(e: ChangeEvent?) {
        waitFor.isEnabled = radios[0].isSelected
        polls.isEnabled = radios[0].isSelected
        decrement.isEnabled = radios[1].isSelected
        partition.isEnabled = radios[2].isSelected
        offset.isEnabled = radios[2].isSelected
        LOG.info("radios:" + radios[2].isSelected + ":" + radios[1].isSelected)
    }

    init {
        setTitle("Configure Kafka consumer for topic $topic")
        init()
    }

    override fun createCenterPanel(): JPanel {
        val deserializers = arrayOf(StringDeserializer::class.java,
                ByteArrayDeserializer::class.java,
                IntegerDeserializer::class.java,
                LongDeserializer::class.java,
                DoubleDeserializer::class.java,
                KafkaAvroDeserializer::class.java).map { it.getSimpleName() }.toTypedArray()
        keyDeserializer = ComboBox(deserializers)
        keyDeserializer.preferredSize = Dimension(40, 24)
        valueDeserializer = ComboBox(deserializers + DecryptingAvroDeserializer::class.java.simpleName)
        valueDeserializer.preferredSize = Dimension(40, 24)
        // ripropone l'ultima scelta: altrimenti torna su String e il valore resta cifrato senza errori
        config.config["deserializer.key"]?.let { keyDeserializer.selectedItem = it }
        config.config["deserializer.value"]?.let { valueDeserializer.selectedItem = it }
        val gridLayout = GridLayout(0, 2)
        val deserizalizerSubPanel = JPanel(gridLayout)
        gridLayout.hgap = 2
        gridLayout.vgap = 2
        deserizalizerSubPanel.addLabelled("Key deserializer", keyDeserializer)
        deserizalizerSubPanel.addLabelled("Value deserializer", valueDeserializer)
        secret = JPasswordField() // solo in memoria, mai salvato
        deserizalizerSubPanel.addLabelled("Decrypt secret", secret)
        // nessun default: parte vuoto, poi ripropone l'ultimo valore usato (mai il secret)
        fun choice(name: String, values: Array<String>) = ComboBox(arrayOf("") + values).apply {
            selectedItem = config.config[name] ?: ""
        }
        secretEncoding = choice(DECRYPT_SECRET_ENCODING, SECRET_ENCODINGS)
        keyBytes = choice(DECRYPT_KEY_BYTES, KEY_SIZES)
        ivBytes = JTextField(config.config[DECRYPT_IV_BYTES] ?: "")
        tagBits = choice(DECRYPT_TAG_BITS, TAG_SIZES)
        payloadEncoding = choice(DECRYPT_PAYLOAD_ENCODING, PAYLOAD_ENCODINGS)
        deserizalizerSubPanel.addLabelled("Secret encoding", secretEncoding)
        deserizalizerSubPanel.addLabelled("AES key length (bytes)", keyBytes)
        deserizalizerSubPanel.addLabelled("IV length (bytes)", ivBytes)
        deserizalizerSubPanel.addLabelled("GCM tag length (bits)", tagBits)
        deserizalizerSubPanel.addLabelled("Payload encoding", payloadEncoding)
        prefixBytes = JTextField(config.config[DECRYPT_PREFIX_BYTES] ?: "")
        prefixAction = choice(DECRYPT_PREFIX_ACTION, PREFIX_ACTIONS)
        deserizalizerSubPanel.addLabelled("Clear prefix length (bytes)", prefixBytes)
        deserizalizerSubPanel.addLabelled("Clear prefix after decrypt", prefixAction)
        deserizalizerSubPanel.border = BorderFactory.createLineBorder(Color.GRAY, 1, true)

        val methodSubPanel = JPanel(GridLayout(3, 5))
        radios = arrayOf("Wait for ", "Recent ", "Specific message at ").map { JRadioButton(it) }
        methodSubPanel.add(radios[0])
        waitFor = JTextField(1.toString())
        methodSubPanel.add(waitFor)
        methodSubPanel.add(JLabel(" messages"))
        polls = JTextField(10.toString())
        methodSubPanel.add(polls)
        methodSubPanel.add(JLabel(" 1s polls"))
        methodSubPanel.add(JLabel(""))

        methodSubPanel.add(radios[1])
        decrement = JTextField(1.toString())
        methodSubPanel.add(decrement)
        methodSubPanel.add(JLabel(" messages"))
        repeat(3) { methodSubPanel.add(JLabel("")) }
        methodSubPanel.add(radios[2])
        partition = JTextField()
        methodSubPanel.add(partition)
        methodSubPanel.add(JLabel(" partition"))
        offset = JTextField()
        methodSubPanel.add(offset)
        methodSubPanel.add(JLabel(" offset"))

        schemaRegistryUrl = JTextField(config.config["schema.registry.url"] ?: "")
        methodSubPanel.add(schemaRegistryUrl)
        methodSubPanel.add(JLabel(" schema registry url"))

        val radioGroup = ButtonGroup()
        radios.forEach {
            radioGroup.add(it)
            it.addChangeListener(this)
        }
        radios[1].isSelected = true
        stateChanged(null)
        printOptionsPanel = PrintOptionsPanel(config)

        return layoutUD(deserizalizerSubPanel, methodSubPanel, printOptionsPanel)
    }

    fun getKeyDeserializer() = if ("KafkaAvroDeserializer" == keyDeserializer.selectedItem) "io.confluent.kafka.serializers." + keyDeserializer.selectedItem else "org.apache.kafka.common.serialization." + keyDeserializer.selectedItem
    fun getValueDeserializer() = when (valueDeserializer.selectedItem) {
        DecryptingAvroDeserializer::class.java.simpleName -> DecryptingAvroDeserializer::class.java.name
        "KafkaAvroDeserializer" -> KafkaAvroDeserializer::class.java.name
        else -> "org.apache.kafka.common.serialization." + valueDeserializer.selectedItem
    }
    private fun decryptParameters() = mapOf(
            DECRYPT_SECRET_ENCODING to secretEncoding.selectedItem as String,
            DECRYPT_KEY_BYTES to keyBytes.selectedItem as String,
            DECRYPT_IV_BYTES to ivBytes.text.trim(),
            DECRYPT_TAG_BITS to tagBits.selectedItem as String,
            DECRYPT_PAYLOAD_ENCODING to payloadEncoding.selectedItem as String,
            DECRYPT_PREFIX_BYTES to prefixBytes.text.trim(),
            DECRYPT_PREFIX_ACTION to prefixAction.selectedItem as String)

    private fun isDecrypting() = valueDeserializer.selectedItem == DecryptingAvroDeserializer::class.java.simpleName

    fun getDecryptConfig(): Map<String, String> =
            if (isDecrypting()) decryptParameters() + (DECRYPT_SECRET to String(secret.password)) else emptyMap()

    override fun doValidate(): ValidationInfo? {
        if (!isDecrypting()) return if (secret.password.isEmpty()) null else ValidationInfo(
                "Select DecryptingAvroDeserializer to use the secret", valueDeserializer)
        return runCatching { decryptorFrom(getDecryptConfig()) }.exceptionOrNull()
                ?.let { ValidationInfo(it.message ?: "Invalid decrypt parameters", valueDeserializer) }
    }

    override fun doOKAction() {
        if (isDecrypting()) config.config.putAll(decryptParameters())
        config.config["deserializer.key"] = keyDeserializer.selectedItem as String
        config.config["deserializer.value"] = valueDeserializer.selectedItem as String
        config.config["schema.registry.url"] = schemaRegistryUrl.text.trim()
        super.doOKAction()
    }
    fun getDecrement() = if (radios[1].isSelected) decrement.text.toInt() else 0
    fun getPartition() = if (radios[2].isSelected) partition.text.toInt() else 0
    fun getOffset() = if (radios[2].isSelected) offset.text.toLong() else 0
    fun getSchemaRegistryUrl() = schemaRegistryUrl.text
    fun getWaitFor() = if (radios[0].isSelected) waitFor.text.toInt() else 0
    fun getPolls() = if (radios[0].isSelected) polls.text.toInt() else 0
    fun getMode() = if (radios[0].isSelected) 0 else if (radios[1].isSelected) 1 else 2
    fun getPrintToEvent() = printOptionsPanel.printToEvent.isSelected
    fun getPrintToFile() = printOptionsPanel.printToFile.isSelected
    fun getPrintToFileName() = printOptionsPanel.file.text
}

