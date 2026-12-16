package com.liyong.kafkaconsume.jdbc;

import lombok.AllArgsConstructor;
import lombok.Data;

import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public class ConnectorFactory {
    private static final String JDBC_URL = "jdbc:postgresql://192.168.126.128:30511/kafka";
    private static final String DB_USER = "zenalert";
    private static final String DB_PASSWORD = "zenalert";
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Map<Long, Connection> connMap = new ConcurrentHashMap<>();

    @Data
    @AllArgsConstructor
    public static class ConnectElement {
        Long key;
        Connection connection;

        public static ConnectElement of(Long key, Connection connection) {
            return new ConnectElement(key, connection);
        }
    }

    public ConnectElement createConnector() throws SQLException {
        long key = RANDOM.nextLong();
        Connection connection = DriverManager.getConnection(JDBC_URL, DB_USER, DB_PASSWORD);
        connMap.put(key, connection);
        return ConnectElement.of(key, connection);
    }

    public Optional<Connection> getConnector(Long key) {
        if (key == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(connMap.get(key));
    }

    public void setAutoCommit(long key, boolean auto) throws SQLException {
        Connection conn = connMap.get(key);
        if (conn != null) {
            conn.setAutoCommit(auto);
        }
    }

    public void close(long key) throws SQLException {
        Connection conn = connMap.remove(key);
        if (conn != null && !conn.isClosed()) {
            conn.close();
        }
    }
}