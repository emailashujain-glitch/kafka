package com.learnkafka.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import tools.jackson.databind.ObjectMapper;
import com.learnkafka.entity.LibraryEvent;
import com.learnkafka.jpa.LibraryEventsRepository;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.springframework.stereotype.Service;

import java.util.Optional;


@Service
@Slf4j
public class LibraryEventsService {


    private final LibraryEventsRepository libraryEventsRepository;


    private final ObjectMapper objectMapper;

    public LibraryEventsService(LibraryEventsRepository libraryEventsRepository, ObjectMapper objectMapper) {
        this.libraryEventsRepository = libraryEventsRepository;

        this.objectMapper = objectMapper;
    }

    public void processLibraryEvent(ConsumerRecord consumerRecord) throws JsonProcessingException {

        LibraryEvent libraryEvent = objectMapper
                .readValue(consumerRecord.value().toString(), LibraryEvent.class);

        log.info("libraryEvent : {}", libraryEvent);

        switch(libraryEvent.getLibraryEventType()){

            case NEW:
                     save(libraryEvent);
                     break;
            case UPDATE:
                validate(libraryEvent);
                save(libraryEvent);
                break;

            default:
                log.info("invalid library event type");
        }

    }

    private void validate(LibraryEvent libraryEvent) {
        if(libraryEvent.getLibraryEventId() == null){
            throw new IllegalArgumentException("Library Event Id is missing");
        }
       Optional<LibraryEvent> libraryEventOptional = libraryEventsRepository
               .findById(libraryEvent.getLibraryEventId());

        if(libraryEventOptional.isEmpty()){
            throw new IllegalArgumentException("Not a valid Library Event");
        }
        log.info("Validation is successfull for Library Event : {}",libraryEventOptional.get());
    }

    private void save(LibraryEvent libraryEvent) {

        libraryEvent.getBook().setLibraryEvent(libraryEvent);
        libraryEventsRepository.save(libraryEvent);
        log.info("Successfully persisted the library event");
    }
}
