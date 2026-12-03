package org.kafkalytic.plugin

import com.intellij.openapi.progress.ProcessCanceledException
import com.intellij.openapi.progress.ProgressIndicator
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import java.time.Duration


fun consume(topic: String, props: Map<String, Any>, dialog: ConsumeDialog, progress: ProgressIndicator, win: MainWindow) {
    // Kafka, Avro e Schema Registry cercano le classi col context class loader: dev'essere quello del plugin
    // per tutta la lettura, non solo alla creazione del consumer
    val contextCL = Thread.currentThread().contextClassLoader
    var consumer: KafkaConsumer<Any, Any>? = null
    try {
        Thread.currentThread().contextClassLoader = ConsumeDialog::class.java.classLoader
        val local = props.toMutableMap()

        local.put("group.id", "kafkalytic")
        local.put("enable.auto.commit", "false")
        local.put("session.timeout.ms", "30000")
        local.put("key.deserializer", Class.forName(dialog.getKeyDeserializer()))
        local.put("value.deserializer", Class.forName(dialog.getValueDeserializer()))
        if (!dialog.getSchemaRegistryUrl().isNullOrEmpty())
            local.put("schema.registry.url", dialog.getSchemaRegistryUrl())
        local.putAll(dialog.getDecryptConfig())

//        local.put("max.poll.records", 1)

        // le proprieta' non vanno loggate: contengono password e secret
        consumer = KafkaConsumer<Any, Any>(local)
        LOG.info("consumer created, mode ${dialog.getMode()}")
        val consumed = when (dialog.getMode()) {
            0 -> {
                consumer.subscribe(listOf(topic))
                read(consumer, dialog.getWaitFor(), dialog.getPolls(), progress, win)
            }
            1 -> {
                consumer.subscribe(listOf(topic))
                consumer.poll(Duration.ofSeconds(10))
                val assignments = consumer.assignment()
                val endOffsets = consumer.endOffsets(assignments)
                LOG.info("Iterating partitions with offsets $endOffsets")
                var expected = 0
                endOffsets.forEach { (partition, offset) ->
                    val from = if (dialog.getDecrement() > offset) 0 else offset - dialog.getDecrement()
                    consumer.seek(partition, from)
                    expected += (offset - from).toInt()
                }
                var count = if (expected > 0) read(consumer, expected, 5, progress, win, true) else 0
                // dopo gli ultimi messaggi resta in ascolto dei nuovi, fino a Stop
                while (!progress.isCanceled) count += read(consumer, Int.MAX_VALUE, 1, progress, win, true)
                count
            }
            else -> {
                val wanted = consumer.partitionsFor(topic).filter { it.partition() == dialog.getPartition() }
                require(wanted.isNotEmpty()) { "Partition ${dialog.getPartition()} does not exist" }
                consumer.assign(wanted.map { TopicPartition(topic, it.partition()) })
                consumer.seek(TopicPartition(topic, dialog.getPartition()), dialog.getOffset())
                read(consumer, 1, 5, progress, win)
            }
        }
        if (consumed == 0 && !progress.isCanceled) info("No messages read from topic $topic")
    } catch (e: ProcessCanceledException) {
        throw e
    } catch (e: Throwable) { // anche gli Error (classe mancante): altrimenti il task muore in silenzio
        // la causa vera (es. "Tag mismatch") sta in fondo alla catena
        val cause = generateSequence(e) { it.cause }.last()
        LOG.warn("consume failed", e)
        error("Cannot read topic $topic\n${cause.javaClass.simpleName}: ${cause.message}", e)
    } finally {
        consumer?.close() // anche dopo Stop o errore: altrimenti resta nel gruppo e la lettura successiva aspetta
        Thread.currentThread().contextClassLoader = contextCL
    }
}

/** Ritorna quanti messaggi ha letto. */
private fun read(consumer: KafkaConsumer<Any, Any>, howMany: Int, polls: Int, progress: ProgressIndicator, win: MainWindow,
                 wholeBatches: Boolean = false): Int {
    var consumed = 0
    repeat(polls) {
        if (progress.isCanceled) {
            return consumed
        }
        val records = consumer.poll(Duration.ofSeconds(3)) as ConsumerRecords<Any, Any>
        // Handle new records
        LOG.info("polling:" + records.count())
        records.forEach { record ->
            win.printMessage(record)
            consumed++
            // con wholeBatches non si scarta il resto del lotto: il prossimo poll riparte dopo
            if (consumed == howMany && !wholeBatches) {
                return consumed
            }
        }
        if (consumed >= howMany) return consumed
    }
    return consumed
}
