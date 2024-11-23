package com.learn.LibraryEventsProducer.controller;

import com.learn.LibraryEventsProducer.domain.LibraryEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Slf4j
public class LibraryEventsController {

    public ResponseEntity<LibraryEvent> postLibraryEvent(@RequestBody LibraryEvent libraryEvent){

        log.info("libraryEvent: {}", libraryEvent);
        return new ResponseEntity<>(libraryEvent, HttpStatus.CREATED);
    }
}
