package com.learn.LibraryEventsProducer.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.learn.LibraryEventsProducer.domain.LibraryEvent;
import com.learn.LibraryEventsProducer.producer.LibraryEventProducer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.ExecutionException;

@RestController
@Slf4j
public class LibraryEventsController {

    @Autowired
    LibraryEventProducer libraryEventProducer;

    @PostMapping("v1/libraryEvent")
    public ResponseEntity<LibraryEvent> postLibraryEvent(@RequestBody LibraryEvent libraryEvent) throws JsonProcessingException, ExecutionException, InterruptedException {

        libraryEventProducer.sendMessageSync(libraryEvent);
        log.info("executed");
        return new ResponseEntity<>(libraryEvent, HttpStatus.CREATED);
    }
}
