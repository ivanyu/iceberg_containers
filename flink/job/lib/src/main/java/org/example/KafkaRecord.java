package org.example;

import org.apache.kafka.common.header.Headers;

/**
 * Wrapper class to preserve Kafka metadata for downstream processing.
 * This allows the dynamic sink to access topic name, headers, and raw payload.
 */
public class KafkaRecord {
    public final String topic;
    public final byte[] key;
    public final byte[] value;
    public final Headers headers;
    public final int partition;
    public final long offset;

    public KafkaRecord(String topic, byte[] key, byte[] value, Headers headers, int partition, long offset) {
        this.topic = topic;
        this.key = key;
        this.value = value;
        this.headers = headers;
        this.partition = partition;
        this.offset = offset;
    }
}
