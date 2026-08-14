package com.rmtronics.edr.ingest;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * {@link DlqRecord} to the {@code RowData} written to {@code edr.dlq_events}, by column name
 * for the same reason as {@link EventRowMapper}.
 *
 * <p>The UTF-8 decode here is the single point at which the original bytes stop being bytes.
 * It happens last, on the way into a STRING column, and never round-trips through a parsed
 * JSON tree — so what lands in {@code raw} is what the sensor sent, malformation included,
 * which is the only version worth replaying.
 */
final class DlqRowMapper implements Serializable {

    private static final long serialVersionUID = 1L;

    static final String RECEIVED_AT = "received_at";
    static final String ERROR = "error";
    static final String RAW = "raw";
    static final String KAFKA_PARTITION = "kafka_partition";
    static final String KAFKA_OFFSET = "kafka_offset";

    private final String[] columns;

    DlqRowMapper(RowType tableRowType) {
        List<String> names = tableRowType.getFieldNames();
        this.columns = names.toArray(new String[0]);
    }

    RowData toRowData(DlqRecord record) {
        GenericRowData row = new GenericRowData(columns.length);
        for (int i = 0; i < columns.length; i++) {
            row.setField(i, valueOf(columns[i], record));
        }
        return row;
    }

    private static Object valueOf(String column, DlqRecord record) {
        return switch (column) {
            case RECEIVED_AT -> EventRowMapper.timestamp(record.receivedAt());
            case ERROR -> EventRowMapper.string(record.error());
            case RAW -> EventRowMapper.string(decode(record.raw()));
            case KAFKA_PARTITION -> record.kafkaPartition();
            case KAFKA_OFFSET -> record.kafkaOffset();
            default -> null;
        };
    }

    private static String decode(byte[] raw) {
        return raw == null ? null : new String(raw, StandardCharsets.UTF_8);
    }
}
