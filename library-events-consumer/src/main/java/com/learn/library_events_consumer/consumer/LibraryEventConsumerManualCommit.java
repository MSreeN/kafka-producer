package com.learn.library_events_consumer.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.learn.library_events_consumer.domain.LibraryEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.HashMap;

@Component
@Slf4j
public class LibraryEventConsumerManualCommit {

    @Autowired
    ObjectMapper objectMapper;

    @KafkaListener(containerFactory = "kafkaMessageListenerContainer",
    topicPartitions = {
            @TopicPartition(topic = "library-events", partitions = "1")
    },
    concurrency = "2")
    public void consumer(ConsumerRecord<Integer, String> consumerRecord, Acknowledgment acknowledgment) throws JsonProcessingException {
        log.info("Consumer library event: {}", consumerRecord.value());
        LibraryEvent libraryEvent = objectMapper.readValue(consumerRecord.value(), LibraryEvent.class);
        if(libraryEvent.getLibraryEventId() == 1) throw new IllegalArgumentException("error");
        if(libraryEvent.getLibraryEventId() == 1) acknowledgment.acknowledge();
    }
}
