package com.learn.LibraryEventsProducer.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.learn.LibraryEventsProducer.domain.LibraryEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

@Component
@Slf4j
public class LibraryEventProducer {

    @Autowired
    KafkaTemplate<Integer, String> kafkaTemplate;

    @Autowired
    ObjectMapper objectMapper;

    public void sendMessage(LibraryEvent libraryEvent) throws JsonProcessingException {
        //When first time making call to kafka, there is a blocking call which gets the broker
        // and topics information and then performs send operation
        var key = libraryEvent.getLibraryEventId();
        var value = objectMapper.writeValueAsString(libraryEvent);

        var completableFuture = kafkaTemplate.send("library-events", key, value);

        completableFuture.whenComplete((sendResult, error) -> {
            if(error!= null){
                handleError(key, value, error);
            }
            else{
                handleSuccess(key, value, sendResult);
            }
        } );
    }

    public void sendMessageSync(LibraryEvent libraryEvent) throws JsonProcessingException, ExecutionException, InterruptedException {
       //get method is like block in spring reactive.
        //you could see a log saying "ProducerConfig values" which prints the fetched values
        var result = kafkaTemplate.send("library-events", libraryEvent.getLibraryEventId(),
                objectMapper.writeValueAsString(libraryEvent)).get();
        handleSuccess(libraryEvent.getLibraryEventId(), libraryEvent.toString(), result);
    }

    private void handleSuccess(Integer key, String value, SendResult<Integer, String> sendResult) {
        log.info("Successfully sent event with key: {} and value: {} to the queue and partition is {}",key, value,
                sendResult.getRecordMetadata());
    }

    private void handleError(Integer key, String value, Throwable error) {
        log.error("Failed to send event with id: {}", key, error);
    }
}
