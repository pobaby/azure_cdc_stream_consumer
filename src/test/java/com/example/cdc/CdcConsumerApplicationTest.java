package com.example.cdc;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for CdcConsumerApplication.
 */
class CdcConsumerApplicationTest {

    @Test
    @DisplayName("Application main class exists")
    void applicationClassExists() {
        assertNotNull(CdcConsumerApplication.class);
    }

    @Test
    @DisplayName("Get config path with no arguments returns default")
    void getConfigPathNoArgs() throws Exception {
        String result = invokeGetConfigPath(new String[]{});
        assertEquals("./application.yml", result);
    }

    @Test
    @DisplayName("Get config path with --config argument")
    void getConfigPathWithConfigArg() throws Exception {
        String result = invokeGetConfigPath(new String[]{"--config", "/path/to/config.yml"});
        assertEquals("/path/to/config.yml", result);
    }

    @Test
    @DisplayName("Get config path with -c argument")
    void getConfigPathWithShortConfigArg() throws Exception {
        String result = invokeGetConfigPath(new String[]{"-c", "/path/to/config.yaml"});
        assertEquals("/path/to/config.yaml", result);
    }

    @Test
    @DisplayName("Get config path with direct yml file argument")
    void getConfigPathWithDirectYmlFile() throws Exception {
        String result = invokeGetConfigPath(new String[]{"my-config.yml"});
        assertEquals("my-config.yml", result);
    }

    @Test
    @DisplayName("Get config path with direct yaml file argument")
    void getConfigPathWithDirectYamlFile() throws Exception {
        String result = invokeGetConfigPath(new String[]{"config.yaml"});
        assertEquals("config.yaml", result);
    }

    @Test
    @DisplayName("Get config path with --config but no value returns default")
    void getConfigPathWithConfigArgNoValue() throws Exception {
        String result = invokeGetConfigPath(new String[]{"--config"});
        assertEquals("./application.yml", result);
    }

    @Test
    @DisplayName("Get config path with -c but no value returns default")
    void getConfigPathWithShortConfigArgNoValue() throws Exception {
        String result = invokeGetConfigPath(new String[]{"-c"});
        assertEquals("./application.yml", result);
    }

    @Test
    @DisplayName("Get config path with multiple arguments")
    void getConfigPathWithMultipleArgs() throws Exception {
        String result = invokeGetConfigPath(new String[]{"--verbose", "--config", "/custom/path.yml"});
        assertEquals("/custom/path.yml", result);
    }

    @Test
    @DisplayName("Get config path ignores non-config arguments")
    void getConfigPathIgnoresNonConfigArgs() throws Exception {
        String result = invokeGetConfigPath(new String[]{"--verbose", "--debug"});
        assertEquals("./application.yml", result);
    }

    @Test
    @DisplayName("Get config path with yml file after other args")
    void getConfigPathWithYmlAfterOtherArgs() throws Exception {
        String result = invokeGetConfigPath(new String[]{"--verbose", "production.yml", "--debug"});
        assertEquals("production.yml", result);
    }

    @Test
    @DisplayName("Get config path with yaml file at last position")
    void getConfigPathWithYamlAtLastPosition() throws Exception {
        String result = invokeGetConfigPath(new String[]{"--verbose", "staging.yaml"});
        assertEquals("staging.yaml", result);
    }

    @Test
    @DisplayName("Get config path with both --config and direct file - config takes priority")
    void getConfigPathWithBothConfigAndDirectFile() throws Exception {
        String result = invokeGetConfigPath(new String[]{"--config", "/config.yml", "other.yml"});
        assertEquals("/config.yml", result);
    }

    /**
     * Helper method to invoke private getConfigPath method.
     */
    private String invokeGetConfigPath(String[] args) throws Exception {
        Method method = CdcConsumerApplication.class.getDeclaredMethod("getConfigPath", String[].class);
        method.setAccessible(true);
        // Need to wrap array in another array for varargs
        return (String) method.invoke(null, new Object[]{args});
    }
}