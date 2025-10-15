package com.slim.recommendation.producer;

import java.util.concurrent.CompletableFuture;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import com.slim.recommendation.common.model.UserEvent;

import lombok.RequiredArgsConstructor;
/**
 * Service responsible for sending user events.
 */

 @RequiredArgsConstructor
 @Component
public class KafkaProducerService {
    private final KafkaTemplate <String,UserEvent> kafkaTemplate;
    @Value("${kafka.topic.user-events}")
    private String userEventTopic;
    /**
     * Send a user event to Kafka broker asynchronously
     *
     * @param event The User Event to send
     */
    public void sendUserEvent(UserEvent event){
        String key = event.getUserId();
        CompletableFuture<SendResult<String,UserEvent>> future = kafkaTemplate.send(userEventTopic,key,event);
        future.whenComplete((result,ex)->{
        if(ex==null){
            //Success
            System.out.println("Topic name:"+result.getRecordMetadata().topic());
            System.out.println(result.getRecordMetadata().partition());
            System.out.println(result.getRecordMetadata().offset());
            System.out.println(result.getRecordMetadata().timestamp());
        }else{
            ex.printStackTrace();
        }
    });
    }   
}
