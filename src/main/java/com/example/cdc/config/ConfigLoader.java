package com.example.cdc.config;

import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;
import org.yaml.snakeyaml.LoaderOptions;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * YAML configuration loader for CDC Stream Consumer.
 * Loads configuration from YAML file and parses into CesStreamConfig object.
 */
public class ConfigLoader {

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(ConfigLoader.class);

    /**
     * Load configuration from YAML file path.
     *
     * @param configPath path to the YAML configuration file
     * @return parsed CesStreamConfig object
     * @throws ConfigLoadException if loading fails
     */
    public CesStreamConfig load(String configPath) throws ConfigLoadException {
        return load(Path.of(configPath));
    }

    /**
     * Load configuration from Path.
     *
     * @param configPath Path to the YAML configuration file
     * @return parsed CesStreamConfig object
     * @throws ConfigLoadException if loading fails
     */
    public CesStreamConfig load(Path configPath) throws ConfigLoadException {
        log.info("Loading configuration from: {}", configPath);

        if (!Files.exists(configPath)) {
            throw new ConfigLoadException("Configuration file not found: " + configPath);
        }

        try (InputStream inputStream = Files.newInputStream(configPath)) {
            Yaml yaml = createYamlParser();
            CesStreamConfig config = yaml.loadAs(inputStream, CesStreamConfig.class);

            // Validate configuration
            validateConfig(config);

            // Resolve environment variables in passwords
            resolveEnvironmentVariables(config);

            log.info("Configuration loaded successfully");
            return config;

        } catch (IOException e) {
            throw new ConfigLoadException("Failed to read configuration file: " + configPath, e);
        }
    }

    /**
     * Load configuration from InputStream.
     *
     * @param inputStream input stream containing YAML content
     * @return parsed CesStreamConfig object
     * @throws ConfigLoadException if loading fails
     */
    public CesStreamConfig load(InputStream inputStream) throws ConfigLoadException {
        try {
            Yaml yaml = createYamlParser();
            CesStreamConfig config = yaml.loadAs(inputStream, CesStreamConfig.class);
            validateConfig(config);
            resolveEnvironmentVariables(config);
            return config;
        } catch (Exception e) {
            throw new ConfigLoadException("Failed to parse configuration from stream", e);
        }
    }

    /**
     * Create YAML parser with proper options.
     */
    private Yaml createYamlParser() {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        return new Yaml(new Constructor(CesStreamConfig.class, options));
    }

    /**
     * Validate required configuration fields.
     *
     * @param config configuration to validate
     * @throws ConfigLoadException if validation fails
     */
    private void validateConfig(CesStreamConfig config) throws ConfigLoadException {
        if (config == null) {
            throw new ConfigLoadException("Configuration is null");
        }

        // Validate source database
        if (config.getSourceDatabase() == null) {
            throw new ConfigLoadException("Source database configuration is required");
        }
        SourceDatabaseConfig dbConfig = config.getSourceDatabase();
        if (dbConfig.getHost() == null || dbConfig.getHost().isEmpty()) {
            throw new ConfigLoadException("Source database host is required");
        }
        if (dbConfig.getDatabase() == null || dbConfig.getDatabase().isEmpty()) {
            throw new ConfigLoadException("Source database name is required");
        }
        if (dbConfig.getAuthType() == AuthenticationType.SQL_AUTH) {
            if (dbConfig.getUsername() == null || dbConfig.getUsername().isEmpty()) {
                throw new ConfigLoadException("Source database username is required for SQL_AUTH");
            }
            // Password validation is deferred until env var resolution
        }

        // Validate message system
        if (config.getMessageSystem() == null) {
            throw new ConfigLoadException("Message system configuration is required");
        }
        MessageSystemConfig msgConfig = config.getMessageSystem();
        if (msgConfig.getType() == null) {
            throw new ConfigLoadException("Message system type is required");
        }
        if (msgConfig.getNamespace() == null || msgConfig.getNamespace().isEmpty()) {
            throw new ConfigLoadException("Message system namespace is required");
        }
        if (msgConfig.getType() == MessageSystemType.EVENT_HUBS) {
            if (msgConfig.getEventHubName() == null || msgConfig.getEventHubName().isEmpty()) {
                throw new ConfigLoadException("Event Hub name is required for EVENT_HUBS type");
            }
        } else if (msgConfig.getType() == MessageSystemType.KAFKA) {
            if (msgConfig.getTopic() == null || msgConfig.getTopic().isEmpty()) {
                throw new ConfigLoadException("Topic is required for KAFKA type");
            }
        }
        if (msgConfig.getConsumerGroup() == null || msgConfig.getConsumerGroup().isEmpty()) {
            msgConfig.setConsumerGroup("$Default");
            log.info("Using default consumer group: $Default");
        }

        // Validate output
        if (config.getOutput() == null) {
            config.setOutput(new OutputConfig());
            log.info("Using default output configuration");
        }

        // Validate parallelism
        if (config.getParallelism() == null) {
            config.setParallelism(new ParallelismConfig());
            log.info("Using default parallelism configuration");
        }

        log.info("Configuration validation passed");
    }

    /**
     * Resolve environment variables in configuration.
     * Supports ${ENV_VAR} syntax for passwords and sensitive data.
     *
     * @param config configuration to resolve
     */
    private void resolveEnvironmentVariables(CesStreamConfig config) {
        // Resolve database password
        SourceDatabaseConfig dbConfig = config.getSourceDatabase();
        if (dbConfig != null && dbConfig.getPassword() != null) {
            String resolved = resolveEnvVar(dbConfig.getPassword());
            dbConfig.setPassword(resolved);
        }

        // Resolve authentication passwords
        MessageSystemConfig msgConfig = config.getMessageSystem();
        if (msgConfig != null && msgConfig.getAuth() != null) {
            AuthenticationConfig auth = msgConfig.getAuth();
            if (auth.getPassword() != null) {
                auth.setPassword(resolveEnvVar(auth.getPassword()));
            }
            if (auth.getConnectionString() != null) {
                auth.setConnectionString(resolveEnvVar(auth.getConnectionString()));
            }
        }

        log.info("Environment variables resolved");
    }

    /**
     * Resolve ${ENV_VAR} pattern to actual environment variable value.
     *
     * @param value value that may contain ${ENV_VAR} pattern
     * @return resolved value or original if not an env var pattern
     */
    private String resolveEnvVar(String value) {
        if (value != null && value.startsWith("${") && value.endsWith("}")) {
            String envVarName = value.substring(2, value.length() - 1);
            String envValue = System.getenv(envVarName);
            if (envValue != null) {
                log.debug("Resolved environment variable {}: {}", envVarName, "***");
                return envValue;
            } else {
                log.warn("Environment variable {} not found, keeping original value", envVarName);
                return value;
            }
        }
        return value;
    }
}