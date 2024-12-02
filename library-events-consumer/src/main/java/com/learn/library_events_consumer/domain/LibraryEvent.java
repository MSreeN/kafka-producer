package com.learn.library_events_consumer.domain;

import com.fasterxml.jackson.annotation.JsonCreator;
import lombok.Data;


@Data
public class LibraryEvent {
    Integer libraryEventId;
    LibraryEventType libraryEventType;
    Book book;

    @JsonCreator
    LibraryEvent(){}
}
