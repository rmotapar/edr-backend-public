package com.rmtronics.edr.ingest;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Hands the payload downstream untouched, with its partition and offset attached.
 *
 * <p>Deliberately not a JSON deserializer: parsing here would mean a parse failure kills the
 * reader, and the whole point of the dead-letter path is that it does not. The Kafka key
 * (the sensor id) is dropped because it is also inside the payload, where it is the version
 * the schema actually validates — the key exists to give one sensor's events a single
 * partition and therefore an order, not to carry data.
 *
 * <p>Public rather than package-private because the streaming detection job consumes the
 * same wire format.
 */
public final class RawEventDeserializationSchema implements KafkaRecordDeserializationSchema<RawEvent> {

    private static final long serialVersionUID = 1L;

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<RawEvent> out) {
        out.collect(new RawEvent(record.value(), record.partition(), record.offset()));
    }

    @Override
    public TypeInformation<RawEvent> getProducedType() {
        return TypeInformation.of(RawEvent.class);
    }
}
