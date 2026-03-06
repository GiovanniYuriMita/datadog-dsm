package com.demo.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ibm.mq.MQGetMessageOptions;
import com.ibm.mq.MQMessage;
import com.ibm.mq.MQQueue;
import com.ibm.mq.MQQueueManager;
import com.ibm.mq.constants.CMQC;

import java.nio.charset.StandardCharsets;
import java.util.Hashtable;
import java.util.concurrent.ThreadLocalRandom;

public final class MqJavaConsumer {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private MqJavaConsumer() {
    }

    public static void main(String[] args) throws Exception {
        String queueManager = getenv("MQ_QUEUE_MANAGER", "QM1");
        String queueName = getenv("MQ_QUEUE_NAME", "DEV.QUEUE.1");
        long minDelay = Long.parseLong(getenv("CONSUMER_DELAY_MIN_MS", "300"));
        long maxDelay = Long.parseLong(getenv("CONSUMER_DELAY_MAX_MS", "1500"));

        while (true) {
            Hashtable<String, Object> props = buildConnectionProps();
            MQQueueManager qmgr = null;
            MQQueue queue = null;
            try {
                qmgr = new MQQueueManager(queueManager, props);
                queue = qmgr.accessQueue(queueName, CMQC.MQOO_INPUT_AS_Q_DEF | CMQC.MQOO_FAIL_IF_QUIESCING);

                MQGetMessageOptions getOpts = new MQGetMessageOptions();
                getOpts.options = CMQC.MQGMO_WAIT | CMQC.MQGMO_FAIL_IF_QUIESCING;
                getOpts.waitInterval = 5000;

                while (true) {
                    MQMessage message = new MQMessage();
                    try {
                        queue.get(message, getOpts);
                    } catch (Exception ex) {
                        continue;
                    }
                    try {
                        byte[] data = new byte[message.getDataLength()];
                        message.readFully(data);
                        String body = new String(data, StandardCharsets.UTF_8);

                        boolean poison = false;
                        try {
                            MAPPER.readTree(body);
                        } catch (Exception parseEx) {
                            poison = true;
                        }

                        long delay = ThreadLocalRandom.current().nextLong(minDelay, maxDelay + 1);
                        Thread.sleep(delay);
                        System.out.printf("MQ JAVA CONSUMER poison=%s payload=%s%n", poison, body);
                    } catch (Exception ex) {
                        System.err.printf("MQ JAVA CONSUMER processing error: %s%n", ex.getMessage());
                    }
                }
            } catch (Exception ex) {
                System.err.printf("MQ JAVA CONSUMER connection failure: %s%n", ex.getMessage());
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
