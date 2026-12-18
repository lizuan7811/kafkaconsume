package com.liyong.kafkaconsume;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.SuperBuilder;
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

//            testSent(producer, topicNmae);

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

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @SuperBuilder
    public static class TestDto {
        private String key;
        private String value;
    }

    /**
     * 1. key=test-A-001      value=ACC-001,10234
     * 2. key=test-A-001      value=ACC-001,10234   ← 重複，應被忽略
     * 3. key=test-A-001      value=ACC-001,10234   ← 重複，應被忽略
     * 4. key=test-poison-001 value=NOPE-999,100    ← 帳號不存在，進 DLQ
     * 5. key=test-A-002      value=ACC-001,100      ← 正常，應入帳
     * ＝＝＝
     * 6. key=test-format-001  value=BADFORMAT     ← 沒逗號，格式錯誤，進 DLQ
     * 7. key=test-format-001  value=BADFORMAT     ← 同一筆重送，dead_letter 不應多一筆
     * 8. key=test-amount-001  value=ACC-001,abc   ← 金額解析失敗，進 DLQ
     * 9. key=test-A-003       value=ACC-001,1     ← 正常，應入帳
     *
     * key=test-amount-001  value=ACC-001,abc
     */
    private static void testSent(Producer<String, String> producer, String topicNmae) {
        List<TestDto> testList = new ArrayList<>();
//        testList.add(TestDto.builder().key("test-A-001").value("ACC-001,10234").build());
//        testList.add(TestDto.builder().key("test-A-001").value("ACC-001,10234").build());
//        testList.add(TestDto.builder().key("test-A-001").value("ACC-001,10234").build());
//        testList.add(TestDto.builder().key("test-poison-001").value("NOPE-999,100").build());
//        testList.add(TestDto.builder().key("test-A-002").value("ACC-001,100").build());

//        testList.add(TestDto.builder().key("format-001").value("BADFORMAT").build());
//        testList.add(TestDto.builder().key("format-001").value("BADFORMAT").build());
//        testList.add(TestDto.builder().key("format-001").value("ACC-001,abc").build());
//        testList.add(TestDto.builder().key("test-A-003").value("ACC-001,1").build());

//        testList.add(TestDto.builder().key("test-amount-001").value("ACC-001,abc").build());
        testList.add(TestDto.builder().key("test-B-001").value("ACC-001,500").build());

        int i = 0;
        for (TestDto testDto : testList) {
            final int seq = i++;
            producer.send(new ProducerRecord<>(topicNmae, testDto.getKey(), testDto.getValue()), (metadata, exception) -> {
                if (exception != null) {
                    System.err.printf("Failed to send #%d message - id: %s, value: [%s], error: %s%n",
                            seq, testDto.getKey(), testDto.getValue(), exception.getMessage());
                    return;
                }
                System.out.printf("Sent #%d message - id: %s, value: [%s] -> %s-%d@%d (ts=%d)%n",
                        seq,
                        testDto.getKey(),
                        testDto.getValue(),
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset(),
                        metadata.timestamp());
            });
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
