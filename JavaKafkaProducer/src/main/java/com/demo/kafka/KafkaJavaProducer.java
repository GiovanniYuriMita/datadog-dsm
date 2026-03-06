package com.demo.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

public final class KafkaJavaProducer {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private KafkaJavaProducer() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrap = getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String topic = getenv("KAFKA_ORDERS_TOPIC", "orders.v1");
        int poisonEvery = Integer.parseInt(getenv("POISON_EVERY", "10"));
        long intervalMs = Long.parseLong(getenv("PRODUCER_INTERVAL_MS", "500"));

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, 10);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 50);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            int i = 0;
            while (true) {
                i++;
                boolean poison = i % poisonEvery == 0;
                String key = UUID.randomUUID().toString();
                String payload = poison ? "{\"broken_json\": \"missing_end\"" : orderJson();
                producer.send(new ProducerRecord<>(topic, key, payload), (metadata, ex) -> {
                    if (ex != null) {
                        System.err.printf("KAFKA JAVA PRODUCER send error: %s%n", ex.getMessage());
                    } else {
                        System.out.printf("KAFKA JAVA PRODUCER poison=%s topic=%s partition=%d offset=%d%n",
                            poison, metadata.topic(), metadata.partition(), metadata.offset());
                    }
                });
                producer.flush();
                Thread.sleep(intervalMs);
            }
        }
    }

    private static String orderJson() throws Exception {
        BigDecimal amount = BigDecimal.valueOf(ThreadLocalRandom.current().nextDouble(10, 2000))
            .setScale(2, RoundingMode.HALF_UP);
        Map<String, Object> payload = Map.of(
            "order_id", UUID.randomUUID().toString().replace("-", ""),
            "amount", amount,
            "timestamp", Instant.now().toString()
        );
        return MAPPER.writeValueAsString(payload);
    }

    private static String getenv(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
