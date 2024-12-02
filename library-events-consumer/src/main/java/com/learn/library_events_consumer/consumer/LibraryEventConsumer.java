package com.learn.library_events_consumer.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

//@Component
@Slf4j
public class LibraryEventConsumer {

    @KafkaListener(topics = "library-events")
    public void consumer(String libraryEvent){
        log.info("Consumer library event: {}", libraryEvent);
    }
}
