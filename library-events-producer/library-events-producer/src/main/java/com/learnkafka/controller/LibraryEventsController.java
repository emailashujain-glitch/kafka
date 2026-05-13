package com.learnkafka.controller;


import com.learnkafka.domain.LibraryEvent;
import com.learnkafka.domain.LibraryEventType;
import com.learnkafka.producer.LibraryEventsProducer;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

@RestController
@Slf4j
public class LibraryEventsController {

    private final LibraryEventsProducer libraryEventsProducer;

    public LibraryEventsController(LibraryEventsProducer libraryEventsProducer) {
        this.libraryEventsProducer = libraryEventsProducer;
    }

    @PostMapping("/v1/libraryevent")
    public ResponseEntity<LibraryEvent> postLibraryEvent(
            @RequestBody @Valid LibraryEvent libraryEvent) throws ExecutionException, InterruptedException, TimeoutException {


        log.info("Library Event {} :", libraryEvent);

       // libraryEventsProducer.sendLibraryEvent(libraryEvent);
        libraryEventsProducer.sendLibraryEvent_approach3(libraryEvent);

        return ResponseEntity.status(HttpStatus.CREATED).body(libraryEvent);

    }

    @PutMapping("/v1/libraryevent")
    public ResponseEntity<?> updateLibraryEvent(
            @RequestBody @Valid LibraryEvent libraryEvent) throws ExecutionException, InterruptedException, TimeoutException {


        log.info("Library Event {} :", libraryEvent);


        ResponseEntity<String> BAD_REQUEST = validateLibraryEvent(libraryEvent);

        // libraryEventsProducer.sendLibraryEvent(libraryEvent);

        if( BAD_REQUEST == null) {
            libraryEventsProducer.sendLibraryEvent_approach3(libraryEvent);
        }

        return ResponseEntity.status(HttpStatus.OK).body(libraryEvent);

    }

    private ResponseEntity<String> validateLibraryEvent(@Valid LibraryEvent libraryEvent) {

        if(libraryEvent.libraryEventId() == null) {
            return  ResponseEntity
                    .status(HttpStatus.BAD_REQUEST)
                    .body("Please provide libraryEventId value");
        }

        if(libraryEvent.libraryEventType() == LibraryEventType.NEW) {
            return  ResponseEntity
                    .status(HttpStatus.BAD_REQUEST)
                    .body("Only LibraryEventType as UPDATE is supported.");
        }
        return null;
    }

}
