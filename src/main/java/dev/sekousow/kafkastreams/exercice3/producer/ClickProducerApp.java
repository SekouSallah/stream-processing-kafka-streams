package dev.sekousow.kafkastreams.exercice3.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class ClickProducerApp {

    public static final String PROFILE_PRODUCER = "producer";

    public static void main(String[] args) {
        System.setProperty("spring.profiles.active", PROFILE_PRODUCER);
        SpringApplication.run(ClickProducerApp.class, args);
    }
}
