package com.slim.recommendation.producer;

import java.util.Random;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.slim.recommendation.common.model.UserEvent;
import com.slim.recommendation.common.model.UserEvent.Category;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
@Component
public class UserEventSimulator {
    @Value("${num-users}")
    private int NUM_USERS;
    @Value("${num-items}")
    private int NUM_ITEMS;
    private static final Category[] CATEGORIES = Category.values();


    private final KafkaProducerService producerService;
    private final Random random = new Random();

    @Scheduled(fixedRate = 2000)
     private void generateEvent(){
        int numEvents = random.nextInt(5) + 1;
        log.info("Generating"+numEvents+"amount of events");
        for(int i = 0;i<numEvents;i++){
            UserEvent newEvent = generateRandomEvent();
            producerService.sendUserEvent(newEvent);
            log.info("Generated: {}", newEvent);
        }
    }
    private UserEvent generateRandomEvent(){
        Category category= CATEGORIES[random.nextInt(CATEGORIES.length)];
        UserEvent.EventType eventType = selectRandomEvents();
        UserEvent newEvent = new UserEvent();
        newEvent=newEvent.builder()
        .userId("user-"+random.nextInt(NUM_USERS))
        .itemId("item-"+random.nextInt(NUM_ITEMS))
        .eventType(eventType)
        .sessionId(UUID.randomUUID().toString().substring(0, 8))
        .category(category)
        .price(selectRandomPrice(category))
        .durationInSeconds(eventType==UserEvent.EventType.VIEW ? generateRandomDuration():null)
        .build();
        return newEvent;
    };
    
   

    private Integer generateRandomDuration(){
        double rand = random.nextDouble();
        if (rand<0.7){
            return random.nextInt(30) + 5;
        }
        else{
            return random.nextInt(300) + 15;
        }
    }
    private UserEvent.EventType selectRandomEvents(){
        int random_number = random.nextInt(100);
        if (random_number<50){
            return UserEvent.EventType.VIEW;
        }else if (random_number<70){
            return UserEvent.EventType.CLICK;
        }else if (random_number<85){
            return UserEvent.EventType.ADD_TO_CART;
        }else if (random_number<90){
            return UserEvent.EventType.WISHLIST;
        }else if (random_number<97){
            return UserEvent.EventType.PURCHASE; 
        }else{
            return UserEvent.EventType.SHARE;
        }
    }
private double selectRandomPrice(Category category) {
    double basePrice;
    switch (category) {
        case ELECTRONICS:
            basePrice = 50 + random.nextDouble() * 950; // $50-$1000
            break;
        case BOOKS:
            basePrice = 5 + random.nextDouble() * 45;   // $5-$50
            break;
        case CLOTHING:
            basePrice = 15 + random.nextDouble() * 185; // $15-$200
            break;
        case HOME_AND_GARDEN:
            basePrice = 20 + random.nextDouble() * 480; // $20-$500
            break;
        case SPORTS_AND_OUTDOORS:
            basePrice = 25 + random.nextDouble() * 275; // $25-$300
            break;
        case TOYS_AND_GAMES:
            basePrice = 10 + random.nextDouble() * 90;  // $10-$100
            break;
        case FOOD_AND_BEVERAGE:
            basePrice = 5 + random.nextDouble() * 95;   // $5-$100
            break;
        case BEAUTY:
            basePrice = 10 + random.nextDouble() * 140; // $10-$150
            break;
        default:
            basePrice = 10 + random.nextDouble() * 90;
    }
    return basePrice;
}
}
