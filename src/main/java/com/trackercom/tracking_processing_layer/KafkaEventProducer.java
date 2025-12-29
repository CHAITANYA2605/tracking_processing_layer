//package com.trackercom.tracking_processing_layer;
//import com.trackercom.tracking_processing_layer.model.ProcessedEvent;
//import lombok.RequiredArgsConstructor;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.stereotype.Service;
//
//import java.util.List;
//
//@Service
//@RequiredArgsConstructor
//public class KafkaEventProducer {
//
//    private final KafkaTemplate<String, Object> kafkaTemplate;
//    public void sendEvent(String topic, ProcessedEvent event) {
//        kafkaTemplate.send(topic, event);
//        System.out.println("📤 Sent event to Kafka: " + event);
//    }
//}
package com.trackercom.tracking_processing_layer;

import com.trackercom.tracking_processing_layer.model.ProcessedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j; // Recommended for logging
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j // Using Slf4j instead of System.out
public class KafkaEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    /**
     * Sends a list of events to the specified Kafka topic.
     */
    public void sendEvents(String topic, List<ProcessedEvent> events) {
        if (events == null || events.isEmpty()) {
            log.info("No events to send to topic: {}", topic);
            return;
        }

        events.forEach(event -> {
            kafkaTemplate.send(topic, event);
        });

        System.out.println("📤 Successfully queued " + events.size() + " events to Kafka topic: " + topic);
    }

    // Keep the single event method if needed for other parts of the app
    public void sendEvent(String topic, ProcessedEvent event) {
        kafkaTemplate.send(topic, event);
        System.out.println("📤 Sent single event to Kafka: {}");
        log.info("📤 Sent single event to Kafka: {}", event);
    }
}