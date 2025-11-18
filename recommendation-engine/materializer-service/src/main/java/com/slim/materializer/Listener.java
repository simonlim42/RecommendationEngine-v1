package com.slim.materializer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.slim.recommendation.common.model.UserEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j;


@Component
@RequiredArgsConstructor
@Log4j
public class Listener {
    private final UserMaterializerService materializerService;
    private final ObjectMapper objectMapper;
    @KafkaListener(
        topics="user-events",
        groupId="user-materialzer-group"
    )
    public void consumeUserEvent(@Header(KafkaHeaders.RECEIVED_KEY) String key, @Payload String rawJson
    ){  
        try{
            //convert byteArray to POJO
        UserEvent event = objectMapper.readValue(rawJson,UserEvent.class);
        materializerService.applyUserEvent(key, event);
        }catch(Exception e){
            log.error("Failed to parse UserEvent for key {}. Raw JSON: {}", key, rawJson, e);
        }

    }

}
