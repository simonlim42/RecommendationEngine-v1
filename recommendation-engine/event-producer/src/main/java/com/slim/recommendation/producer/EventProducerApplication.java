package com.slim.recommendation.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class EventProducerApplication {
    public static void main(String[] args){
        SpringApplication.run(EventProducerApplication.class,args);
    }
	
}
