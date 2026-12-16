package com.liyong.kafkaconsume;

import com.liyong.kafkaconsume.jdbc.ConnectorFactory;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.record.TimestampType;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.*;

public class BasicConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "192.168.126.128:30092");
        props.put("group.id", "liyong-group");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");

        Consumer<String, String> consumer = new KafkaConsumer<>(props);
        String topicName = "BankTransaction";
        consumer.subscribe(Collections.singletonList(topicName));

        try {
            System.out.println("Start listen incoming message ...");
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    String topic = record.topic();
                    int partition = record.partition();
                    long offset = record.offset();
                    TimestampType timeStampType = record.timestampType();
                    long timeStamp = record.timestamp();
                    String msgKey = record.key();
                    String msgValue = record.value();
                    System.out.println(topic + "-" + partition + "-" + offset + " : (" + record.key() + ", " + record.value() + ")");

                    atomicTransaction(msgKey, "ACC-001", BigDecimal.valueOf(10234));

                }
                try {
                    consumer.commitSync();
                } catch (CommitFailedException commitFailedException) {
                    System.err.println("Commit failed: " + commitFailedException.getMessage());
                    commitFailedException.printStackTrace();
                }

            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            consumer.close();
            System.out.println("Message consume compled!");
        }
    }

    private static void atomicTransaction(String msgId, String acctId, BigDecimal amount)
            throws SQLException {
        ConnectorFactory connectorFactory = new ConnectorFactory();
        ConnectorFactory.ConnectElement connectElement = connectorFactory.createConnector();
        Long key = connectElement.getKey();
        Connection connection = connectElement.getConnection();
        boolean originalAutoCommit = connection.getAutoCommit();

        int maxRetries = 3;
        boolean committed = false;
        Exception lastException = null;

        try {
            connection.setAutoCommit(false);

            for (int attempt = 1; attempt <= maxRetries; attempt++) {
                try {
                    insertProcessedMessage(connection, msgId);
                    insertTransferLedgerMessage(connection, msgId, acctId, amount);
                    updateAccountBalance(connection, acctId, amount);
                    connection.commit();
                    committed = true;
                    break;
                } catch (SQLException e) {
                    lastException = e;
                    try {
                        connection.rollback();
                    } catch (SQLException rollbackEx) {
                        e.addSuppressed(rollbackEx);
                    }


                    if ("23505".equals(e.getSQLState())) {
                        System.out.println("Duplicate message_id ignored:" + msgId);
                        return;
                    }
                    System.err.printf("Attempt %d/%d failed for msgId=%s: %s %n", attempt, maxRetries, msgId, e.getMessage());
                } catch (Exception e) {
                    lastException = e;
                    try {
                        connection.rollback();
                    } catch (SQLException rollbackEx) {
                        e.addSuppressed(rollbackEx);
                    }
                }
            }

            if (!committed && lastException != null) {
                if (lastException instanceof SQLException sqlEx) {
                    throw sqlEx;
                }
                throw new SQLException("Transaction failed after" + maxRetries + "attempts", lastException);
            }


        } finally {
            try {
                connection.setAutoCommit(originalAutoCommit);
            } catch (SQLException ignored) {
            }
            connectorFactory.close(key);
        }
    }

    static void insertProcessedMessage(Connection connection, String messageId) throws SQLException {
        String insertSql = "INSERT INTO processed_message (message_id) VALUES (?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(insertSql)) {
            preparedStatement.setString(1, messageId);
            preparedStatement.executeUpdate();
        }
    }

    static void insertTransferLedgerMessage(Connection connection, String messageId, String accountId, BigDecimal amount)
            throws SQLException {
        String insertSql = "INSERT INTO transfer_ledger (message_id, account_id, amount) VALUES (?, ?, ?)";
        try (PreparedStatement preparedStatement = connection.prepareStatement(insertSql)) {
            preparedStatement.setString(1, messageId);
            preparedStatement.setString(2, accountId);
            preparedStatement.setBigDecimal(3, amount);
            preparedStatement.executeUpdate();
        }
    }

    static void updateAccountBalance(Connection connection, String acctId, BigDecimal amount) throws SQLException {
        String updateSql = "UPDATE account_balance SET balance = balance + ? WHERE account_id = ?";
        try (PreparedStatement preparedStatement = connection.prepareStatement(updateSql)) {
            preparedStatement.setBigDecimal(1, amount);
            preparedStatement.setString(2, acctId);
            preparedStatement.executeUpdate();
        }
    }
}