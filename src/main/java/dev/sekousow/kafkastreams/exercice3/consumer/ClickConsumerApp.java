package dev.sekousow.kafkastreams.exercice3.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class ClickConsumerApp {

    public static final String PROFILE_CONSUMER = "consumer";

    public static void main(String[] args) {
        System.setProperty("spring.profiles.active", PROFILE_CONSUMER);
        SpringApplication.run(ClickConsumerApp.class, args);
    }
}
