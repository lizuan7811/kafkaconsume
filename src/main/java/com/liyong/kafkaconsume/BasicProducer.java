package com.liyong.kafkaconsume;

import org.apache.kafka.clients.producer.*;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;

public class BasicProducer {

    private final static SecureRandom secureRandom = new SecureRandom();
    private static List<String> UUIDLISTTABLE = new ArrayList<String>();
    private final static int MOD = 10;

    static {
        UUIDLISTTABLE = uuidListTable();
    }

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "192.168.126.128:30092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        props.put("enable.idempotence", "true");
        props.put("acks", "all");

        Producer<String, String> producer = new KafkaProducer<>(props);
        String topicNmae = "BankTransaction";
        try {
            System.out.println("Start sending message");
            int msgidRange = UUIDLISTTABLE.size();
            for (int i = 0; i < 1000; ++i) {
                String msgId = UUIDLISTTABLE.get(i % msgidRange);

                String acct = getRandAcct().get(i % MOD);

                String value = acct + "," + getRandValue();
                final int seq = i; // 若迴圈變數 i 非 effectively final，先接成 final 區域變數
                producer.send(new ProducerRecord<>(topicNmae, msgId, value), (metadata, exception) -> {
                    if (exception != null) {
                        System.err.printf("Failed to send #%d message - id: %s, value: [%s], error: %s%n",
                                seq, msgId, value, exception.getMessage());
                        return;
                    }
                    System.out.printf("Sent #%d message - id: %s, value: [%s] -> %s-%d@%d (ts=%d)%n",
                            seq,
                            msgId,
                            value,
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset(),
                            metadata.timestamp());
                });
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
            System.out.println("Message sending compled!");
        }
    }

    private static List<String> uuidListTable() {
        List<String> listTable = new ArrayList<String>();
        for (int i = 0; i < 100; ++i) {
            listTable.add(UUID.randomUUID().toString());
        }
        return listTable;
    }

    private static List<String> getRandAcct() {
        List<String> acctTable = new ArrayList<String>();
        for (int i = 0; i < MOD - 1; ++i) {
            char c = (char) ('a' + secureRandom.nextInt(26));
            int d = secureRandom.nextInt(MOD - 1);
            acctTable.add(String.format("%c%03d", c, d));
        }
        acctTable.add("ACC-001");
        return acctTable;
    }

    private static String getRandValue() {
        long d = secureRandom.nextLong(1_000_000_00L);
        return String.valueOf(d);
    }
}
