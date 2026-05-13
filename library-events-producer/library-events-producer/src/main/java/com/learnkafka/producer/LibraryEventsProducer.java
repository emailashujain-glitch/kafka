package com.learnkafka.producer;

import com.learnkafka.domain.LibraryEvent;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@Slf4j
public class LibraryEventsProducer {

    private final KafkaTemplate<Integer,String> kafkaTemplate;

    private final ObjectMapper objectMapper;

    @Value("${spring.kafka.topic}")
    private String topicName;

    public LibraryEventsProducer(KafkaTemplate<Integer, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public CompletableFuture<SendResult<Integer, String>> sendLibraryEvent(LibraryEvent libraryEvent) {
           Integer key = libraryEvent.libraryEventId();
           String value = objectMapper.writeValueAsString(libraryEvent);

           //1. Blocking call to fetch topic MetaData
           //2. Send message happens - returns CompletableFuture
          return kafkaTemplate
                   .send(topicName, key, value)
                   .whenComplete((sendResult, throwable) -> {

                       if(throwable != null ) {
                           handleFailure(key, value, throwable);

                       } else {
                           handleSuccess(key, value , sendResult);
                       }

                   });

    }


    public SendResult<Integer, String> sendLibraryEvent_approach2(LibraryEvent libraryEvent) throws ExecutionException, InterruptedException, TimeoutException {
        Integer key = libraryEvent.libraryEventId();
        String value = objectMapper.writeValueAsString(libraryEvent);

        //1. Blocking call to fetch topic MetaData
        //2. Block and wait until message is sent to kafka cluster
        var sendResult = kafkaTemplate
                .send(topicName, key, value).get(3, TimeUnit.SECONDS);

        handleSuccess(key, value, sendResult);


        return sendResult;


    }


    public CompletableFuture<SendResult<Integer, String>>  sendLibraryEvent_approach3(LibraryEvent libraryEvent) throws ExecutionException, InterruptedException, TimeoutException {
        Integer key = libraryEvent.libraryEventId();
        String value = objectMapper.writeValueAsString(libraryEvent);


        var producerRecord = createProducerRecord(key, value);

        //1. Blocking call to fetch topic MetaData
        //2. Block and wait until message is sent to kafka cluster
        //1. Blocking call to fetch topic MetaData
        //2. Send message happens - returns CompletableFuture
        return kafkaTemplate
                .send(producerRecord)
                .whenComplete((sendResult, throwable) -> {

                    if(throwable != null ) {
                        handleFailure(key, value, throwable);

                    } else {
                        handleSuccess(key, value , sendResult);
                    }

                });


    }

    private ProducerRecord<Integer, String> createProducerRecord(Integer key, String value) {

        List<Header> recordHeaders = List.of(new RecordHeader("event-source","scanner".getBytes()));
        return new ProducerRecord<Integer, String >(topicName, null, key, value,recordHeaders);
    }

    private void handleSuccess(Integer key, String value, SendResult<Integer, String> sendResult) {

        log.info("Message with key: {} and value: {} successfully sent to partition: {}", key, value, sendResult.getRecordMetadata().partition());
    }

    private void handleFailure(Integer key, String value, Throwable throwable) {
       log.error("Exception while sending the message: {}", throwable.getMessage(), throwable);
    }
}
