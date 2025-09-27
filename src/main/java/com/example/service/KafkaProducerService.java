package com.example.service;

import com.example.model.RecordMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.util.concurrent.ListenableFutureCallback;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.List;
import java.util.Arrays;

@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.producer.topic:outgoing-topic}")
    private String topic;

    @Value("${app.producer.topics:outgoing-topic-1,outgoing-topic-2}")
    private String topicsProperty;

    public KafkaProducerService(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public List<String> getTopics() {
        return Arrays.asList(topicsProperty.split(","));
    }

    public void send(RecordMessage msg) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(msg);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize RecordMessage", e);
            return;
        }

        kafkaTemplate.send(topic, payload).addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
            @Override
            public void onSuccess(SendResult<String, String> result) {
                log.info("Sent message to topic={} partition={} offset={}",
                         result.getRecordMetadata().topic(),
                         result.getRecordMetadata().partition(),
                         result.getRecordMetadata().offset());
            }

            @Override
            public void onFailure(Throwable ex) {
                log.error("Failed to send message to topic={}", topic, ex);
            }
        });
    }

    public void sendToAllTopics(RecordMessage msg) {
        String payload;
        try {
            payload = objectMapper.writeValueAsString(msg);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize RecordMessage", e);
            return;
        }
        for (String topic : getTopics()) {
            kafkaTemplate.send(topic.trim(), 0, "key1", payload).addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
                @Override
                public void onSuccess(SendResult<String, String> result) {
                    log.info("Sent message to topic={} partition={} offset={}",
                             result.getRecordMetadata().topic(),
                             result.getRecordMetadata().partition(),
                             result.getRecordMetadata().offset());
                }
                @Override
                public void onFailure(Throwable ex) {
                    log.error("Failed to send message to topic={}", topic, ex);
                }
            });
        }
    }
}
