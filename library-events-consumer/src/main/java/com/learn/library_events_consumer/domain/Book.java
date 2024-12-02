package com.learn.library_events_consumer.domain;

import lombok.Data;

@Data
public class Book {
    Integer bookId;
    String bookName;
    String bookAuthor;
}
