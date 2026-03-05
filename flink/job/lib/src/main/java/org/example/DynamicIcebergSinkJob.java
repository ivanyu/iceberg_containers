package org.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.sink.dynamic.DynamicIcebergSink;
import org.apache.iceberg.flink.sink.dynamic.DynamicRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

/**
 * Main Flink job that ingests Kafka Avro messages into Iceberg tables using the dynamic sink.
 *
 * <p>Configuration is read from environment variables:
 * <ul>
 *   <li>{@code KAFKA_BOOTSTRAP_SERVERS} - Kafka bootstrap servers (required)</li>
 *   <li>{@code SCHEMA_REGISTRY_URL} - Schema Registry URL (required)</li>
 *   <li>{@code KAFKA_TOPICS} - Comma-separated list of Kafka topics to consume (required)</li>
 *   <li>{@code KAFKA_SECURITY_PROTOCOL} - Security protocol (default: {@code PLAINTEXT})</li>
 *   <li>{@code KAFKA_CA_CERT} - CA certificate PEM content (for SSL)</li>
 *   <li>{@code KAFKA_ACCESS_CERT} - Client certificate PEM content (for SSL)</li>
 *   <li>{@code KAFKA_ACCESS_KEY} - Client private key PEM content (for SSL)</li>
 *   <li>{@code ICEBERG_REST_URI} - Iceberg REST catalog URI (required)</li>
 *   <li>{@code ICEBERG_CREDENTIAL} - Iceberg REST catalog credential (required)</li>
 *   <li>{@code ICEBERG_WAREHOUSE} - Iceberg warehouse name (required)</li>
 *   <li>{@code S3_ENDPOINT} - S3-compatible endpoint (optional, for MinIO etc.)</li>
 *   <li>{@code S3_ACCESS_KEY} - S3 access key (required)</li>
 *   <li>{@code S3_SECRET_KEY} - S3 secret key (required)</li>
 *   <li>{@code S3_PATH_STYLE_ACCESS} - Use path-style access (default: {@code false})</li>
 *   <li>{@code S3_REGION} - S3 region (default: {@code us-east-1})</li>
 * </ul>
 */
public class DynamicIcebergSinkJob {

    public static void main(String[] args) throws Exception {
        final String kafkaBootstrapServers = requireEnv("KAFKA_BOOTSTRAP_SERVERS");
        final String schemaRegistryUrl = requireEnv("SCHEMA_REGISTRY_URL");
        final List<String> topics = Arrays.stream(requireEnv("KAFKA_TOPICS").split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toList());
        final String icebergRestUri = requireEnv("ICEBERG_REST_URI");
        final String icebergCredential = requireEnv("ICEBERG_CREDENTIAL");
        final String icebergWarehouse = requireEnv("ICEBERG_WAREHOUSE");
        final String s3Endpoint = System.getenv("S3_ENDPOINT");
        final String s3AccessKey = requireEnv("S3_ACCESS_KEY");
        final String s3SecretKey = requireEnv("S3_SECRET_KEY");
        final String s3PathStyleAccess = getEnvOrDefault("S3_PATH_STYLE_ACCESS", "false");
        final String s3Region = getEnvOrDefault("S3_REGION", "us-east-1");

        final String securityProtocol = getEnvOrDefault("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT");
        final String caCert = System.getenv("KAFKA_CA_CERT");
        final String accessCert = System.getenv("KAFKA_ACCESS_CERT");
        final String accessKey = System.getenv("KAFKA_ACCESS_KEY");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
            org.apache.flink.streaming.api.environment.CheckpointConfig
                .ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        KafkaRecordDeserializationSchema<KafkaRecord> deserializer =
            new KafkaRecordDeserializationSchema<KafkaRecord>() {
                @Override
                public void deserialize(ConsumerRecord<byte[], byte[]> record,
                                        Collector<KafkaRecord> out) throws IOException {
                    out.collect(new KafkaRecord(
                        record.topic(),
                        record.key(),
                        record.value(),
                        record.headers(),
                        record.partition(),
                        record.offset()
                    ));
                }

                @Override
                public TypeInformation<KafkaRecord> getProducedType() {
                    return TypeInformation.of(KafkaRecord.class);
                }
            };

        var kafkaSourceBuilder = KafkaSource.<KafkaRecord>builder()
            .setBootstrapServers(kafkaBootstrapServers)
            .setTopics(topics)
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setDeserializer(deserializer);

        if ("SSL".equalsIgnoreCase(securityProtocol)) {
            Properties sslProps = new Properties();
            sslProps.setProperty("security.protocol", "SSL");
            sslProps.setProperty("ssl.truststore.type", "PEM");
            sslProps.setProperty("ssl.truststore.certificates", unescapePem(caCert));
            sslProps.setProperty("ssl.keystore.type", "PEM");
            sslProps.setProperty("ssl.keystore.certificate.chain", unescapePem(accessCert));
            sslProps.setProperty("ssl.keystore.key", unescapePem(accessKey));
            kafkaSourceBuilder.setProperties(sslProps);
        }

        KafkaSource<KafkaRecord> kafkaSource = kafkaSourceBuilder.build();

        DataStream<KafkaRecord> kafkaRecords = env.fromSource(
            kafkaSource,
            WatermarkStrategy.noWatermarks(),
            "Kafka Source"
        ).uid("kafka-source");

        Configuration hadoopConf = new Configuration();
        hadoopConf.set("fs.s3a.access.key", s3AccessKey);
        hadoopConf.set("fs.s3a.secret.key", s3SecretKey);
        hadoopConf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        if (s3Endpoint != null && !s3Endpoint.isEmpty()) {
            hadoopConf.set("fs.s3a.endpoint", s3Endpoint);
            hadoopConf.set("fs.s3a.path.style.access", s3PathStyleAccess);
        }

        Map<String, String> catalogProperties = new HashMap<>();
        catalogProperties.put("uri", icebergRestUri);
        catalogProperties.put("credential", icebergCredential);
        catalogProperties.put("scope", "PRINCIPAL_ROLE:ALL");
        catalogProperties.put("warehouse", icebergWarehouse);
        catalogProperties.put("s3.access-key-id", s3AccessKey);
        catalogProperties.put("s3.secret-access-key", s3SecretKey);
        catalogProperties.put("client.region", s3Region);
        catalogProperties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        if (s3Endpoint != null && !s3Endpoint.isEmpty()) {
            catalogProperties.put("s3.endpoint", s3Endpoint);
            catalogProperties.put("s3.path-style-access", s3PathStyleAccess);
        }

        CatalogLoader catalogLoader = CatalogLoader.rest(
            "rest_catalog",
            hadoopConf,
            catalogProperties
        );

        KafkaRecordToDynamicRecordGenerator generator = new KafkaRecordToDynamicRecordGenerator(
            schemaRegistryUrl);
        DynamicIcebergSink.forInput(kafkaRecords)
            .generator((record, out) -> {
                try {
                    DynamicRecord dynamicRecord = generator.convert(record);
                    out.collect(dynamicRecord);
                } catch (Exception e) {
                    throw new RuntimeException("Failed to convert KafkaRecord to DynamicRecord", e);
                }
            })
            .catalogLoader(catalogLoader)
            .writeParallelism(1)
            .append()
            .uid("iceberg-dynamic-sink");

        env.execute("Dynamic Iceberg Sink Job");
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            throw new IllegalStateException("Required environment variable " + name + " is not set");
        }
        return value;
    }

    private static String getEnvOrDefault(String name, String defaultValue) {
        String value = System.getenv(name);
        return (value != null && !value.isEmpty()) ? value : defaultValue;
    }

    private static String unescapePem(String pem) {
        return pem.replace("\\n", "\n");
    }
}
