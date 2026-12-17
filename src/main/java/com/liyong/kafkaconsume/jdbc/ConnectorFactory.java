package com.liyong.kafkaconsume.jdbc;

import com.liyong.kafkaconsume.config.ConfigLoader;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

public class ConnectorFactory {
    private static Properties properties;

    private static String JDBC_URL;
    private static String DB_USER;
    private static String DB_PASSWORD;
    private final static SecureRandom RANDOM = new SecureRandom();

    static {
        properties = ConfigLoader.loadFromClassPath("application.properties");
        JDBC_URL = properties.getProperty("JDBC_URL");
        DB_USER = properties.getProperty("DB_USER");
        DB_PASSWORD = properties.getProperty("DB_PASSWORD");
    }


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