package com.example.kafka;

import com.example.model.RecordMessage;
import com.example.service.ProcessorService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class MessageListener {

    private final ObjectMapper objectMapper;
    private final ProcessorService processorService;

    public MessageListener(ProcessorService processorService) {
        this.processorService = processorService;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @KafkaListener(topics = "${kafka.topic:records}", containerFactory = "kafkaListenerContainerFactory")
    public void listen(ConsumerRecord<String, String> record, Acknowledgment ack, @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition) {
        try {
            String payload = record.value();
            RecordMessage msg = objectMapper.readValue(payload, RecordMessage.class);
            processorService.accept(msg, ack);
        } catch (Exception e) {
            // log and ack to avoid poison-pill loops; in production consider DLQ
            System.err.println("Failed to parse message: " + e.getMessage());
            try { ack.acknowledge(); } catch (Exception ignore) {}
        }
    }
}
