package com.learn.LibraryEventsProducer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.IntegerSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.*;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class AutoCreateConfig {

//    @Value("${spring.kafka.topic}")
//    private String topicName;
//
//    @Value("${spring.kafka.producer.bootstrap-servers}")
//    private String bootstrapServers;


    @Bean
    public KafkaTemplate<Integer, String> kafkaTemplate(){
        KafkaTemplate<Integer, String> template = new KafkaTemplate<>(producerFactory());
        template.setDefaultTopic("library-events");
        return  template;
    }

//    @Bean
//    public KafkaAdmin kafkaAdmin(){
//        Map<String, Object> configs = new HashMap<>();
//        //this AdminClientConfig is equivalent to the properties that are specified in yml or
//        // properties file
//        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
//        return new KafkaAdmin(configs);
//    }

//    @Bean
//    public NewTopic newTopic(){
//        return new NewTopic(topicName, 2, (short) 1);
//    }

    @Bean
    public ProducerFactory<Integer, String> producerFactory(){
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.RETRIES_CONFIG, 100);
//        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        configs.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 1000);
        configs.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5000);
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class);
        configs.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        configs.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 5000);
        configs.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        return new DefaultKafkaProducerFactory<>(configs);
    }
}
