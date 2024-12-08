package com.learn.library_events_consumer.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class LibraryEventConsumer {

    @KafkaListener(topicPartitions = {
            @TopicPartition(topic = "library-events", partitions = "1")
    })
    public void consumer(String libraryEvent){
        log.info("Consumer library event: {}", libraryEvent);
    }
}
