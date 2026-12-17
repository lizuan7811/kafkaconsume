package com.liyong.kafkaconsume.config;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;

public class ConfigLoader {
    public static Properties loadFromClassPath(String resourcePath) {

        Properties properties = new Properties();
        Path normalizedPath = Paths.get(resourcePath).normalize();

        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        if (classLoader == null) {
            classLoader = ConfigLoader.class.getClassLoader();
        }

        try (InputStream inputStream = classLoader.getResourceAsStream(normalizedPath.toString())) {
            if (inputStream == null) {
                throw new IllegalArgumentException("ClassPath resource not found or undefined error: " + normalizedPath);
            }
            properties.load(inputStream);
            return properties;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

}
