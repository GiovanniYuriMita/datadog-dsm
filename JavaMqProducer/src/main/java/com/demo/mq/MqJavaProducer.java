package com.demo.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQPutMessageOptions;
import com.ibm.mq.MQQueue;
import com.ibm.mq.MQQueueManager;
import com.ibm.mq.constants.CMQC;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Hashtable;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

public final class MqJavaProducer {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private MqJavaProducer() {
    }

    public static void main(String[] args) throws Exception {
        String queueManager = getenv("MQ_QUEUE_MANAGER", "QM1");
        String queueName = getenv("MQ_QUEUE_NAME", "DEV.QUEUE.1");
        int poisonEvery = Integer.parseInt(getenv("POISON_EVERY", "12"));
        long sleepMs = Long.parseLong(getenv("PRODUCER_INTERVAL_MS", "1000"));

        int i = 0;
        while (true) {
            Hashtable<String, Object> props = buildConnectionProps();
            MQQueueManager qmgr = null;
            MQQueue queue = null;
            try {
                qmgr = new MQQueueManager(queueManager, props);
                queue = qmgr.accessQueue(queueName, CMQC.MQOO_OUTPUT | CMQC.MQOO_FAIL_IF_QUIESCING);

                while (true) {
                    i++;
                    boolean poison = i % poisonEvery == 0;
                    String payload = poison ? "{\"invalid_json\":\"oops\"" : buildOrderPayload();
                    try {
                        MQMessage message = new MQMessage();
                        message.format = CMQC.MQFMT_STRING;
                        message.characterSet = 1208;
                        message.write(payload.getBytes(StandardCharsets.UTF_8));

                        message.setStringProperty("x_datadog_trace_id", UUID.randomUUID().toString());
                        message.setStringProperty("x_datadog_span_id", UUID.randomUUID().toString());
                        message.setStringProperty("content_type", "application/json");

                        queue.put(message, new MQPutMessageOptions());
                        System.out.printf("MQ JAVA PRODUCER sent poison=%s payload=%s%n", poison, payload);
                    } catch (Exception ex) {
                        throw ex;
                    }
                    Thread.sleep(sleepMs);
                }
            } catch (Exception ex) {
                System.err.printf("MQ JAVA PRODUCER connection/publish failure: %s%n", ex.getMessage());
                ex.printStackTrace(System.err);
                Thread.sleep(5000);
            } finally {
                closeQuietly(queue);
                disconnectQuietly(qmgr);
            }
        }
    }

    private static Hashtable<String, Object> buildConnectionProps() {
        Hashtable<String, Object> props = new Hashtable<>();
        props.put(CMQC.HOST_NAME_PROPERTY, getenv("MQ_HOST", "mq"));
        props.put(CMQC.PORT_PROPERTY, Integer.parseInt(getenv("MQ_PORT", "1414")));
        props.put(CMQC.CHANNEL_PROPERTY, getenv("MQ_CHANNEL", "DEV.APP.SVRCONN"));
        props.put(CMQC.USER_ID_PROPERTY, getenv("MQ_APP_USER", "app"));
        props.put(CMQC.PASSWORD_PROPERTY, getenv("MQ_APP_PASSWORD", "passw0rd"));
        props.put(CMQC.TRANSPORT_PROPERTY, CMQC.TRANSPORT_MQSERIES_CLIENT);
        return props;
    }

    private static String buildOrderPayload() throws Exception {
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

    private static void closeQuietly(MQQueue queue) {
        if (queue == null) {
            return;
        }
        try {
            queue.close();
        } catch (Exception ignored) {
            // Ignore cleanup errors.
        }
    }

    private static void disconnectQuietly(MQQueueManager qmgr) {
        if (qmgr == null) {
            return;
        }
        try {
            qmgr.disconnect();
        } catch (Exception ignored) {
            // Ignore cleanup errors.
        }
    }
}
