package com.liyong.kafkaconsume;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import com.liyong.kafkaconsume.jdbc.ConnectorFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.*;

public class BasicConsumer {
    private static final String SQL_STATE_UNIQUE_VIOLATION = "23505";
    private static final String SQL_STATE_NUMERIC_OVERFLOW = "22003";
    private static final String SQL_STATE_DEADLOCK = "40P01";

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

                    try {
                        atomicTransaction(msgKey, msgValue);
                    } catch (IllegalArgumentException | NonRetryableTransactionException e) {
                        insertDeadLetter(msgKey, msgValue, "Occur exception, save to dead lock table, msgId=" + msgKey + ", " + e.getMessage());
                    }

                    try {
//                        Thread.sleep(15000);
                        consumer.commitSync(Map.of(new TopicPartition(topicName, partition), new OffsetAndMetadata(offset + 1)));
                    } catch (CommitFailedException commitFailedException) {

                        System.err.printf("Skip commit for %s-%d@%d(msgId=%s) due to error: %s%n", topic, partition, offset, msgKey, commitFailedException.getMessage());

                        commitFailedException.printStackTrace();
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            consumer.close();
            System.out.println("Message consume compled!");
        }
    }

    private static void atomicTransaction(String msgId, String msgValue)
            throws SQLException {
        if (msgId == null || msgId.isBlank() || msgValue == null) {
            throw new IllegalArgumentException("Invalid message key or value = " + msgId);
        }

        String[] valueArr = msgValue.split(",");
        if (valueArr.length < 2) {
            throw new IllegalArgumentException("Malformed msgValue: " + msgValue);
        }

        String acctId = valueArr[0].trim();
        BigDecimal amount = new BigDecimal(valueArr[1].trim());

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

                    int affected = updateAccountBalance(connection, acctId, amount);
                    if (affected == 0) {
                        throw new NonRetryableTransactionException("Account Not found: " + acctId);
                    }
                    connection.commit();
                    return;
                } catch (NonRetryableTransactionException non) {
                    rollbackQuietly(connection);
//                    return;
                    throw non;
                } catch (SQLException e) {
                    rollbackQuietly(connection);
                    String sqlState = e.getSQLState();

                    if (SQL_STATE_UNIQUE_VIOLATION.equalsIgnoreCase(e.getSQLState())) {
                        System.out.println("Duplicate message_id ignored:" + msgId);
                        return;
                    }
                    if (SQL_STATE_NUMERIC_OVERFLOW.equalsIgnoreCase(e.getSQLState())) {
                        throw new NonRetryableTransactionException("Numeric overflow for msgId=" + msgId);
//                        return;
                    }

                    lastException = e;

                    System.err.printf("Attempt %d/%d failed for msgId=%s: %s %n", attempt, maxRetries, msgId, e.getMessage());

                    if (!SQL_STATE_DEADLOCK.equalsIgnoreCase(sqlState) && attempt == maxRetries) {
                        break;
                    }
                }
            }
            throw new RuntimeException("Transaction failed after " + maxRetries + "attempts for msgId= " + msgId, lastException);
//
        } finally {
            try {
                connection.setAutoCommit(originalAutoCommit);
            } catch (SQLException ignored) {
            }
            connectorFactory.close(key);
        }
    }

    private static void rollbackQuietly(Connection connection) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            System.err.println("Rollback failed: " + e.getMessage());
        }
    }

    private static final class NonRetryableTransactionException extends RuntimeException {
        NonRetryableTransactionException(String message) {
            super(message);
        }

        NonRetryableTransactionException(String message, Throwable cause) {
            super(message, cause);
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

    static void insertDeadLetter(String messageId, String msgValue, String errorReason)
            throws SQLException {
        String insertSql = "INSERT INTO dead_letter (message_id, msg_value, error_reason) VALUES (?, ?, ?) ON CONFLICT (message_id) DO NOTHING;";
        ConnectorFactory connectorFactory = new ConnectorFactory();
        ConnectorFactory.ConnectElement connectElement = connectorFactory.createConnector();
        try (Connection connection = connectElement.getConnection(); PreparedStatement preparedStatement = connection.prepareStatement(insertSql)) {
            preparedStatement.setString(1, messageId);
            preparedStatement.setString(2, msgValue);
            preparedStatement.setString(3, errorReason);
            preparedStatement.executeUpdate();
        }
    }

    static int updateAccountBalance(Connection connection, String acctId, BigDecimal amount) throws SQLException {
        String updateSql = "UPDATE account_balance SET balance = balance + ? WHERE account_id = ?";
        try (PreparedStatement preparedStatement = connection.prepareStatement(updateSql)) {
            preparedStatement.setBigDecimal(1, amount);
            preparedStatement.setString(2, acctId);
            return preparedStatement.executeUpdate();
        }
    }
}