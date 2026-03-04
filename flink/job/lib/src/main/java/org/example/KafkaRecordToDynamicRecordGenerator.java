package org.example;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.flink.sink.dynamic.DynamicRecord;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Converts KafkaRecord to DynamicRecord for the dynamic Iceberg sink.
 * Fetches schemas from Schema Registry and converts Avro to Iceberg format.
 */
public class KafkaRecordToDynamicRecordGenerator implements Serializable {
    private static final long serialVersionUID = 1L;

    private transient SchemaRegistryClient schemaRegistryClient;
    private transient KafkaAvroDeserializer deserializer;
    private transient Map<Integer, org.apache.avro.Schema> avroSchemaCache;
    private transient Map<Integer, org.apache.iceberg.Schema> icebergSchemaCache;
    private transient Map<Integer, PartitionSpec> partitionSpecCache;
    private final String schemaRegistryUrl;

    public KafkaRecordToDynamicRecordGenerator(String schemaRegistryUrl) {
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    private SchemaRegistryClient getSchemaRegistryClient() {
        if (schemaRegistryClient == null) {
            Map<String, Object> config = new HashMap<>();
            if (schemaRegistryUrl.contains("@")) {
                config.put("basic.auth.credentials.source", "URL");
            }
            schemaRegistryClient = new CachedSchemaRegistryClient(
                Collections.singletonList(schemaRegistryUrl), 100, config);
        }
        return schemaRegistryClient;
    }

    private KafkaAvroDeserializer getDeserializer() {
        if (deserializer == null) {
            deserializer = new KafkaAvroDeserializer(getSchemaRegistryClient());
        }
        return deserializer;
    }

    private void ensureCachesInitialized() {
        if (avroSchemaCache == null) {
            avroSchemaCache = new HashMap<>();
            icebergSchemaCache = new HashMap<>();
            partitionSpecCache = new HashMap<>();
        }
    }

    /**
     * Convert KafkaRecord to DynamicRecord.
     */
    public DynamicRecord convert(KafkaRecord kafkaRecord) throws Exception {
        // Confluent format: [0 byte][4-byte schema ID][Avro data]
        if (kafkaRecord.value == null || kafkaRecord.value.length < 5) {
            throw new IllegalArgumentException("Invalid Confluent wire format: value too short");
        }

        ByteBuffer buffer = ByteBuffer.wrap(kafkaRecord.value);
        byte magicByte = buffer.get();
        if (magicByte != 0) {
            throw new IllegalArgumentException("Invalid Confluent wire format: magic byte must be 0");
        }

        int schemaId = buffer.getInt();

        ensureCachesInitialized();

        org.apache.avro.Schema avroSchema = avroSchemaCache.computeIfAbsent(schemaId, id -> {
            try {
                String schemaString = getSchemaRegistryClient().getSchemaById(id).canonicalString();
                return new org.apache.avro.Schema.Parser().parse(schemaString);
            } catch (Exception e) {
                throw new RuntimeException("Failed to fetch schema for ID: " + id, e);
            }
        });

        org.apache.iceberg.Schema icebergSchema = icebergSchemaCache.computeIfAbsent(schemaId, id -> {
            return AvroSchemaUtil.toIceberg(
                org.apache.iceberg.shaded.org.apache.avro.Schema.parse(avroSchema.toString())
            );
        });

        PartitionSpec spec = partitionSpecCache.computeIfAbsent(schemaId, id -> {
            return PartitionSpec.builderFor(icebergSchema)
                .day("timestamp")
                .build();
        });

        GenericRecord genericRecord = (GenericRecord) getDeserializer().deserialize(
            kafkaRecord.topic,
            kafkaRecord.value
        );

        RowData rowData = convertToRowData(genericRecord, avroSchema);

        TableIdentifier tableId = TableIdentifier.of("default", kafkaRecord.topic);

        return new DynamicRecord(
            tableId,
            "main",
            icebergSchema,
            rowData,
            spec,
            DistributionMode.NONE,
            1
        );
    }

    private RowData convertToRowData(GenericRecord record, org.apache.avro.Schema schema) {
        List<org.apache.avro.Schema.Field> fields = schema.getFields();
        GenericRowData rowData = new GenericRowData(fields.size());

        for (int i = 0; i < fields.size(); i++) {
            org.apache.avro.Schema.Field field = fields.get(i);
            Object value = record.get(field.name());
            rowData.setField(i, convertValue(value, field.schema()));
        }

        return rowData;
    }

    private Object convertValue(Object value, org.apache.avro.Schema schema) {
        if (value == null) {
            return null;
        }

        if (schema.getType() == org.apache.avro.Schema.Type.UNION) {
            for (org.apache.avro.Schema subSchema : schema.getTypes()) {
                if (subSchema.getType() != org.apache.avro.Schema.Type.NULL) {
                    return convertValue(value, subSchema);
                }
            }
            return null;
        }

        switch (schema.getType()) {
            case STRING:
                return StringData.fromString(value.toString());
            case INT:
                return ((Number) value).intValue();
            case LONG:
                if (schema.getLogicalType() != null &&
                    schema.getLogicalType().getName().equals("timestamp-millis")) {
                    return TimestampData.fromInstant(Instant.ofEpochMilli((Long) value));
                }
                return ((Number) value).longValue();
            case FLOAT:
                return ((Number) value).floatValue();
            case DOUBLE:
                return ((Number) value).doubleValue();
            case BOOLEAN:
                return value;
            case BYTES:
                if (value instanceof ByteBuffer) {
                    ByteBuffer bb = (ByteBuffer) value;
                    byte[] bytes = new byte[bb.remaining()];
                    bb.get(bytes);
                    return bytes;
                }
                return value;
            case FIXED:
                if (value instanceof org.apache.avro.generic.GenericFixed) {
                    return ((org.apache.avro.generic.GenericFixed) value).bytes();
                }
                return value;
            case RECORD:
                if (value instanceof GenericRecord) {
                    return convertToRowData((GenericRecord) value, schema);
                }
                return value;
            case ARRAY:
                return value;
            case MAP:
                return value;
            case ENUM:
                return StringData.fromString(value.toString());
            default:
                return value;
        }
    }
}
