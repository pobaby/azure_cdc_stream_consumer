package com.example.cdc.connector;

import com.example.cdc.config.AuthenticationType;
import com.example.cdc.config.MessageSystemConfig;
import com.example.cdc.faulttolerance.Checkpoint;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Kafka connector implementation using Kafka client SDK.
 * Consumes change events from Apache Kafka.
 */
public class KafkaConnector implements SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(KafkaConnector.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(100);

    private MessageSystemConfig config;
    private KafkaConsumer<String, String> consumer;
    private volatile boolean running = false;
    private final AtomicReference<Checkpoint> currentCheckpoint = new AtomicReference<>();
    private Thread consumerThread;

    @Override
    public void initialize(MessageSystemConfig config) throws ConnectorException {
        this.config = config;

        try {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getNamespace());
            props.put(ConsumerConfig.GROUP_ID_CONFIG,
                config.getConsumerGroup() != null ? config.getConsumerGroup() : "cdc-consumer-group");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");  // Manual commit

            // Configure SASL authentication
            if (config.getAuth() != null && config.getAuth().getType() == AuthenticationType.SASL_PLAIN) {
                props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
                props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
                props.put(SaslConfigs.SASL_JAAS_CONFIG,
                    "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                    "username=\"" + config.getAuth().getUsername() + "\" " +
                    "password=\"" + config.getAuth().getPassword() + "\";");
            }

            this.consumer = new KafkaConsumer<>(props);
            log.info("Kafka connector initialized for topic: {}", config.getTopic());

        } catch (Exception e) {
            throw new ConnectorException("Failed to initialize Kafka connector: " + e.getMessage(), e);
        }
    }

    @Override
    public void startConsuming(MessageListener listener) throws ConnectorException {
        if (consumer == null) {
            throw new ConnectorException("Connector not initialized");
        }

        running = true;

        // Subscribe to topic
        consumer.subscribe(Collections.singletonList(config.getTopic()));

        // Seek to saved checkpoint if available
        Checkpoint savedCheckpoint = currentCheckpoint.get();
        if (savedCheckpoint != null && savedCheckpoint.isValid()) {
            seekToCheckpoint(savedCheckpoint);
            log.info("Resuming from checkpoint: {}", savedCheckpoint);
        }

        // Start polling thread
        consumerThread = new Thread(() -> {
            while (running) {
                try {
                    ConsumerRecords<String, String> records = consumer.poll(POLL_TIMEOUT);
                    for (ConsumerRecord<String, String> record : records) {
                        if (!running) {
                            break;
                        }

                        Message message = new Message(
                            record.value(),
                            String.valueOf(record.partition()),
                            record.offset(),
                            Instant.ofEpochMilli(record.timestamp()),
                            record.key()
                        );

                        listener.onMessage(message);

                        // Update checkpoint
                        currentCheckpoint.set(message.toCheckpoint("KAFKA", config.getTopic()));
                    }
                } catch (Exception e) {
                    log.error("Error polling from Kafka: {}", e.getMessage());
                    listener.onError(e);
                }
            }
        });
        consumerThread.start();

        log.info("Started consuming from Kafka topic: {}", config.getTopic());
    }

    @Override
    public void stopConsuming() {
        running = false;
        if (consumerThread != null) {
            consumerThread.interrupt();
            try {
                consumerThread.join(Duration.ofSeconds(5).toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        log.info("Stopped consuming from Kafka");
    }

    @Override
    public Checkpoint getCurrentCheckpoint() {
        return currentCheckpoint.get();
    }

    @Override
    public void seekToCheckpoint(Checkpoint checkpoint) throws ConnectorException {
        if (checkpoint == null || !checkpoint.isValid()) {
            return;
        }

        try {
            TopicPartition tp = new TopicPartition(
                checkpoint.getSourceName(),
                Integer.parseInt(checkpoint.getPartitionId())
            );
            consumer.seek(tp, checkpoint.getSequenceNumber());
            currentCheckpoint.set(checkpoint);
            log.info("Seeking to offset {} for partition {}", checkpoint.getSequenceNumber(), checkpoint.getPartitionId());
        } catch (Exception e) {
            throw new ConnectorException("Failed to seek to checkpoint: " + e.getMessage(), e);
        }
    }

    @Override
    public void commitCheckpoint(Checkpoint checkpoint) {
        if (checkpoint == null || consumer == null) {
            return;
        }

        try {
            TopicPartition tp = new TopicPartition(
                checkpoint.getSourceName(),
                Integer.parseInt(checkpoint.getPartitionId())
            );
            Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> offsets = new HashMap<>();
            offsets.put(tp, new org.apache.kafka.clients.consumer.OffsetAndMetadata(checkpoint.getSequenceNumber()));
            consumer.commitSync(offsets);
            log.debug("Offset committed: {}", checkpoint);
        } catch (Exception e) {
            log.error("Failed to commit offset: {}", e.getMessage());
        }
    }

    @Override
    public List<String> getPartitions() {
        if (consumer == null || config == null) {
            return new ArrayList<>();
        }

        List<PartitionInfo> partitionInfos = consumer.partitionsFor(config.getTopic());
        List<String> partitions = new ArrayList<>();
        if (partitionInfos != null) {
            for (PartitionInfo pi : partitionInfos) {
                partitions.add(String.valueOf(pi.partition()));
            }
        }
        return partitions;
    }

    @Override
    public String getSourceType() {
        return "KAFKA";
    }

    @Override
    public String getSourceName() {
        return config != null ? config.getTopic() : "unknown";
    }

    @Override
    public void close() {
        stopConsuming();
        if (consumer != null) {
            try {
                consumer.close();
                log.info("Kafka connector closed");
            } catch (Exception e) {
                log.warn("Error closing Kafka consumer: {}", e.getMessage());
            }
        }
    }
}