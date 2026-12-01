package com.eards.dispatch_service.messaging;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.eards_events.emergency.EmergencyCreated;
import com.eards_events.emergency.EmergencyEventTypes;
import com.eards_events.envelope.EventEnvelope;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

@Component
@Slf4j
@RequiredArgsConstructor
public class EmergencyEventsListener {

    private final ObjectMapper objectMapper; // tools.jackson.databind.ObjectMapper

    //
    @KafkaListener(topics = "emergency.events")
    public void onMessage(ConsumerRecord<String, String> record) {
        String eventType = header(record, "eventType");
        if (eventType == null) {
            log.warn("Message without eventType header, skipping");
            return;
        }

        switch (eventType) {
            case EmergencyEventTypes.EMERGENCY_CREATED -> handleCreated(record.value());
            default -> log.warn("Ignoring unknown event type {}", eventType);
        }
    }

    private void handleCreated(String json) {
        EventEnvelope<EmergencyCreated> envelope = objectMapper.readValue(
                json, new TypeReference<EventEnvelope<EmergencyCreated>>() {
                });

        log.info("Received {} eventId={} emergencyId={} priority={}",
                envelope.eventType(),
                envelope.eventId(),
                envelope.data().emergencyId(),
                envelope.data().priority());
    }

    private String header(ConsumerRecord<?, ?> record, String name) {
        Header h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
