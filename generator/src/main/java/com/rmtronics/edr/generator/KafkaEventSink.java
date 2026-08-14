package com.rmtronics.edr.generator;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * The producer. One instance is shared by every generator thread — {@link KafkaProducer}
 * is thread-safe and batches across callers, so a producer per thread would only
 * fragment the batches it is here to build.
 */
final class KafkaEventSink implements EventSink {

    private final Producer<String, byte[]> producer;
    private final String topic;
    private final LongAdder failures = new LongAdder();
    private final AtomicReference<String> firstError = new AtomicReference<>();
    private final Callback callback = (metadata, exception) -> {
        if (exception != null) {
            failures.increment();
            firstError.compareAndSet(null, exception.toString());
        }
    };

    KafkaEventSink(GeneratorConfig config) {
        this.topic = config.topic();
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "edr-generator");
        props.put(ProducerConfig.ACKS_CONFIG, config.acks());
        // kafka-clients has defaulted enable.idempotence to true since 3.0, and idempotence
        // *requires* acks=all — leaving it on makes any other --acks a startup ConfigException
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, Boolean.toString("all".equals(config.acks())));
        // batching is the whole throughput story: linger trades a few ms of latency for
        // full batches, and compression only pays once a batch has something to dedupe
        props.put(ProducerConfig.LINGER_MS_CONFIG, Integer.toString(config.lingerMs()));
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(config.batchSize()));
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, config.compression());
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, Long.toString(128L * 1024 * 1024));
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public void send(String key, byte[] value) {
        // key = sensor_id, and that is a design decision, not a formality: it puts every
        // event from one sensor in one partition, in order. The rules are sensor-scoped,
        // so the ingest and detection paths never need a shuffle to reunite a chain —
        // the partitioning did it at write time.
        producer.send(new ProducerRecord<>(topic, key, value), callback);
    }

    @Override
    public long failures() {
        return failures.sum();
    }

    String firstError() {
        return firstError.get();
    }

    @Override
    public void close() {
        producer.flush();
        producer.close(Duration.ofSeconds(30));
    }
}
