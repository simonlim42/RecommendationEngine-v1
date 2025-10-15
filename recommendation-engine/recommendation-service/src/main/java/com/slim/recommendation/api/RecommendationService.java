package com.slim.recommendation.api;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@EnableKafkaStreams
@SpringBootApplication
public class RecommendationService {
    public static void main (String[] args){
        SpringApplication.run(RecommendationService.class,args);
    }
}
