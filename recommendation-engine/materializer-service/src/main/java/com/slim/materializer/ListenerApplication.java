package com.slim.materializer;


import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;

@EnableKafka
@SpringBootApplication
@KafkaListener
public class ListenerApplication {
    public static void main(String[] args){
        SpringApplication.run(ListenerApplication.class,args);
    }
}
