package com.learn.library_events_consumer.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;

@Configuration
@Slf4j
public class KafkaConsumerConfig {


    @Bean
    ConcurrentKafkaListenerContainerFactory<?, ?> kafkaMessageListenerContainer(){
        ConcurrentKafkaListenerContainerFactory<Integer, String> container =
                new ConcurrentKafkaListenerContainerFactory<>();
        container.setConsumerFactory(consumerFactory());
        container.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        container.setCommonErrorHandler(defaultErrorHandler());
//        container.getContainerProperties().setSyncCommits(false);
        container.setCommonErrorHandler(defaultErrorHandler());
        return container;
    }

    public ConsumerFactory<Integer, String> consumerFactory() {
        HashMap<String, Object> hashMap = new HashMap<>();
        hashMap.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        hashMap.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class);
        hashMap.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        hashMap.put(ConsumerConfig.GROUP_ID_CONFIG, "library-events-listener-group-5");
        hashMap.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new DefaultKafkaConsumerFactory<>(hashMap);
    }

    public DefaultErrorHandler defaultErrorHandler(){
//        BackOff with interval and no.of retry attempts
        FixedBackOff fixedBackOff = new FixedBackOff(1000L, 3L);
        DefaultErrorHandler defaultErrorHandler = new DefaultErrorHandler(fixedBackOff);
        defaultErrorHandler.setRetryListeners((record, ex, deliveryAttempt) -> {
            log.info("Retrying reading the record, retry count: {}", deliveryAttempt);
        });
        return  defaultErrorHandler;
    }
}
