package com.example.service;

import com.example.model.RecordMessage;
import com.example.repository.RecordRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.validation.ConstraintViolation;
import javax.validation.Validation;
import javax.validation.Validator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class ProcessorService {

    private final RecordRepository repository;
    private final MeterRegistry meterRegistry;
    private final Validator validator;
    private final KafkaProducerService kafkaProducerService;

    private final List<BufferedRecord> buffer = new ArrayList<>();

    private final AtomicInteger inBuffer = new AtomicInteger(0);

    private Counter processedCounter;
    private Counter failedCounter;
    private Timer batchTimer;

    @Value("${app.batch-size:100}")
    private int batchSize;

    public ProcessorService(RecordRepository repository, MeterRegistry meterRegistry, KafkaProducerService kafkaProducerService) {
        this.repository = repository;
        this.meterRegistry = meterRegistry;
        this.validator = Validation.buildDefaultValidatorFactory().getValidator();
        this.kafkaProducerService = kafkaProducerService;
    }

    @PostConstruct
    public void initMetrics() {
        this.processedCounter = meterRegistry.counter("kafka_poc.processed.count");
        this.failedCounter = meterRegistry.counter("kafka_poc.failed.count");
        this.batchTimer = meterRegistry.timer("kafka_poc.batch.insert.timer");
        meterRegistry.gauge("kafka_poc.buffer.size", inBuffer);
    }

    public void accept(RecordMessage msg, Acknowledgment ack) {
        // validate
        Set<ConstraintViolation<RecordMessage>> violations = validator.validate(msg);
        if (!violations.isEmpty()) {
            failedCounter.increment();
            // log and ack to skip problematic messages
            System.err.println("Validation failed: " + violations);
            ack.acknowledge();
            return;
        }

        // normalize
        msg.normalize();

        // buffer with acknowledgment
        synchronized (buffer) {
            buffer.add(new BufferedRecord(msg, ack));
            int size = inBuffer.incrementAndGet();
            if (size >= batchSize) {
                // flush synchronously
                flushInternal();
            }
        }
    }

    @Scheduled(fixedDelayString = "${app.flush-interval-ms:5000}")
    public void scheduledFlush() {
        synchronized (buffer) {
            if (!buffer.isEmpty()) {
                flushInternal();
            }
        }
    }

    private void flushInternal() {
        if (buffer.isEmpty()) return;

        // snapshot
        List<BufferedRecord> toFlush = new ArrayList<>(buffer);
        buffer.clear();
        inBuffer.set(0);

        List<RecordMessage> msgs = new ArrayList<>(toFlush.size());
        for (BufferedRecord br : toFlush) msgs.add(br.msg);

        try {
            batchTimer.recordCallable(() -> {
                repository.batchInsert(msgs);
                return null;
            });
            // send to all Kafka topics and ack all
            for (BufferedRecord br : toFlush) {
                kafkaProducerService.sendToAllTopics(br.msg);
                br.ack.acknowledge();
                processedCounter.increment();
            }
        } catch (Exception e) {
            failedCounter.increment();
            System.err.println("Batch insert failed: " + e.getMessage());
            // do not ack so Kafka will redeliver
        }
    }

    private static class BufferedRecord {
        final RecordMessage msg;
        final Acknowledgment ack;

        BufferedRecord(RecordMessage msg, Acknowledgment ack) {
            this.msg = msg;
            this.ack = ack;
        }
    }
}
