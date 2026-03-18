package com.satya.taskqueue.worker.config;

import com.satya.taskqueue.core.event.JobEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties.AckMode;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Creates separate {@link ConcurrentKafkaListenerContainerFactory} beans for
 * each priority tier, giving each its own thread pool and concurrency setting.
 *
 * <p>All factories share common consumer settings (bootstrap servers, group ID,
 * read-committed isolation, manual ACK) but differ in the number of concurrent
 * listener threads:
 *
 * <ul>
 *   <li><b>highFactory</b>  — {@code task.high} (6 partitions → 6 threads)</li>
 *   <li><b>mediumFactory</b> — {@code task.medium} (3 partitions → 3 threads)</li>
 *   <li><b>lowFactory</b>   — {@code task.low} (1 partition → 1 thread)</li>
 *   <li><b>dlqFactory</b>   — {@code task.dlq} (1 partition → 1 thread)</li>
 * </ul>
 *
 * <p>Manual ACK mode ({@link AckMode#MANUAL_IMMEDIATE}) ensures that offsets are
 * committed only after the job has been fully processed (or re-enqueued for retry),
 * preventing message loss on consumer crash.
 */
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    // ── Shared base config ────────────────────────────────────────────────────

    private Map<String, Object> baseConsumerProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Read only committed messages (exactly-once consumer side)
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.satya.taskqueue.core.event");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, JobEvent.class.getName());
        return props;
    }

    private ConcurrentKafkaListenerContainerFactory<String, JobEvent> buildFactory(int concurrency) {
        ConsumerFactory<String, JobEvent> cf =
                new DefaultKafkaConsumerFactory<>(baseConsumerProps());

        ConcurrentKafkaListenerContainerFactory<String, JobEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(concurrency);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    // ── Per-priority factories ─────────────────────────────────────────────────

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, JobEvent> highFactory() {
        return buildFactory(6);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, JobEvent> mediumFactory() {
        return buildFactory(3);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, JobEvent> lowFactory() {
        return buildFactory(1);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, JobEvent> dlqFactory() {
        return buildFactory(1);
    }
}
