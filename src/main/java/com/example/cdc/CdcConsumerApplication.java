package com.example.cdc;

import com.example.cdc.config.CesStreamConfig;
import com.example.cdc.config.ConfigLoadException;
import com.example.cdc.config.ConfigLoader;
import com.example.cdc.connector.ConnectorException;
import com.example.cdc.service.CdcConsumerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Paths;

/**
 * Main application entry point for CDC Stream Consumer.
 */
public class CdcConsumerApplication {

    private static final Logger log = LoggerFactory.getLogger(CdcConsumerApplication.class);

    private static CdcConsumerService service;

    public static void main(String[] args) {
        log.info("CDC Stream Consumer starting...");

        try {
            // Load configuration
            String configPath = getConfigPath(args);
            log.info("Using configuration file: {}", configPath);

            ConfigLoader loader = new ConfigLoader();
            CesStreamConfig config = loader.load(Paths.get(configPath));

            // Create and start service
            service = new CdcConsumerService(config);

            // Register shutdown hook for graceful stop
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutdown signal received");
                if (service != null) {
                    service.stop();
                }
            }));

            // Start consumption
            service.start();
            log.info("CDC Stream Consumer started successfully");

            // Keep main thread alive
            while (service.isRunning()) {
                Thread.sleep(1000);
            }

        } catch (ConfigLoadException e) {
            log.error("Failed to load configuration: {}", e.getMessage());
            System.exit(1);
        } catch (ConnectorException e) {
            log.error("Failed to initialize connector: {}", e.getMessage());
            System.exit(1);
        } catch (InterruptedException e) {
            log.info("Application interrupted");
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("Unexpected error: {}", e.getMessage(), e);
            System.exit(1);
        }

        log.info("CDC Stream Consumer stopped");
    }

    /**
     * Get configuration file path from command line arguments.
     * Default to ./application.yml if not specified.
     *
     * @param args command line arguments
     * @return configuration file path
     */
    private static String getConfigPath(String[] args) {
        if (args.length > 0) {
            for (int i = 0; i < args.length; i++) {
                if (args[i].equals("--config") || args[i].equals("-c")) {
                    if (i + 1 < args.length) {
                        return args[i + 1];
                    }
                }
                // Check if argument is a file path (ends with .yml or .yaml)
                if (args[i].endsWith(".yml") || args[i].endsWith(".yaml")) {
                    return args[i];
                }
            }
        }
        return "./application.yml";
    }
}