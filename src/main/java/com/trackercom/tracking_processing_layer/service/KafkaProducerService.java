package com.trackercom.tracking_processing_layer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.trackercom.tracking_processing_layer.model.ProcessedEvent;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topic.processed-events:processed-events}")
    private String topicName;

    public void sendProcessedEvent(ProcessedEvent event) {
        try {
            String eventJson = objectMapper.writeValueAsString(event);
            String key = event.getId() != null ? event.getId() : event.getUserId();

            CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(topicName, key, eventJson);

            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    log.debug("Successfully sent processed event to Kafka topic {} with key {}", topicName, key);
                } else {
                    log.error("Failed to send processed event to Kafka topic {} with key {}", topicName, key, ex);
                }
            });

        } catch (JsonProcessingException e) {
            log.error("Error serializing processed event to JSON: {}", e.getMessage(), e);
        }
    }
}

