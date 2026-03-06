package com.demo.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

public final class KafkaJavaConsumer {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private KafkaJavaConsumer() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String topic = getenv("KAFKA_ORDERS_TOPIC", "orders.v1");
        String dlqTopic = getenv("KAFKA_DLQ_TOPIC", "orders.v1.dlq");
        String groupId = getenv("KAFKA_GROUP_ID", "orders-java-consumer");
        long minDelay = Long.parseLong(getenv("CONSUMER_DELAY_MIN_MS", "200"));
        long maxDelay = Long.parseLong(getenv("CONSUMER_DELAY_MAX_MS", "1300"));
        int randomFailEvery = Integer.parseInt(getenv("RANDOM_FAIL_EVERY", "15"));

        Properties cp = new Properties();
        cp.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        cp.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        cp.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        cp.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cp.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        cp.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "50");

        Properties pp = new Properties();
        pp.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        pp.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        pp.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cp);
             KafkaProducer<String, String> dlqProducer = new KafkaProducer<>(pp)) {
            consumer.subscribe(Collections.singletonList(topic));
            int processed = 0;

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                records.forEach(record -> {
                    try {
                        long delay = ThreadLocalRandom.current().nextLong(minDelay, maxDelay + 1);
                        Thread.sleep(delay);

                        boolean parseFail = false;
                        try {
                            MAPPER.readTree(record.value());
                        } catch (Exception ex) {
                            parseFail = true;
                        }

                        if (parseFail) {
                            String dlqValue = String.format(
                                "{\"error\":\"poison-pill\",\"topic\":\"%s\",\"partition\":%d,\"offset\":%d,\"payload\":%s}",
                                record.topic(), record.partition(), record.offset(), quote(record.value()));
                            dlqProducer.send(new ProducerRecord<>(dlqTopic, UUID.randomUUID().toString(), dlqValue));
                            System.err.printf("KAFKA JAVA CONSUMER poison pill -> DLQ topic=%s offset=%d%n", dlqTopic, record.offset());
                        } else {
                            System.out.printf("KAFKA JAVA CONSUMER processed topic=%s partition=%d offset=%d%n",
                                record.topic(), record.partition(), record.offset());
                        }
                    } catch (Exception ex) {
                        System.err.printf("KAFKA JAVA CONSUMER processing error: %s%n", ex.getMessage());
                    }
                });

                processed += records.count();
                if (processed > 0 && processed % randomFailEvery == 0) {
                    System.err.println("KAFKA JAVA CONSUMER simulated processing spike/error");
                }

                consumer.commitAsync(new OffsetCommitCallback() {
                    @Override
                    public void onComplete(Map<TopicPartition, OffsetAndMetadata> offsets, Exception exception) {
                        if (exception != null) {
                            System.err.printf("KAFKA JAVA CONSUMER commit error: %s%n", exception.getMessage());
                        }
                    }
                });
            }
        }
    }

    private static String quote(String input) {
        return "\"" + input.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String getenv(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
