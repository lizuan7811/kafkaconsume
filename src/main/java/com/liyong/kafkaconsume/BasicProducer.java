package com.liyong.kafkaconsume;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.security.SecureRandom;
import java.util.Properties;
import java.util.UUID;

public class BasicProducer {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "192.168.126.128:30092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        Producer<String, String> producer = new KafkaProducer<>(props);
        String topicNmae = "BankTransaction";
        int msgCounter = 0;
        try {
            System.out.println("Start sending message");
            SecureRandom secureRandom = new SecureRandom();

            producer.send(new ProducerRecord<>(topicNmae, UUID.randomUUID().toString(), "Hello"));
            producer.send(new ProducerRecord<>(topicNmae, UUID.randomUUID().toString(), "Hello2"));
            producer.send(new ProducerRecord<>(topicNmae, "8703147", "Hello2"));
            producer.send(new ProducerRecord<>(topicNmae, "8703147", "Hello2"));
            msgCounter += 4;
            System.out.println("Send" + msgCounter + " message to kafka");
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            producer.close();
            System.out.println("Message sending compled!");
        }
    }
}
