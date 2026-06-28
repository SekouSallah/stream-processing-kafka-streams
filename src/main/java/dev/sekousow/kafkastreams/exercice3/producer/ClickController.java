package dev.sekousow.kafkastreams.exercice3.producer;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.ResponseBody;

@Controller
public class ClickController {

    private static final String CLICKS_TOPIC = "clicks";
    private static final String DEFAULT_USER = "user1";
    private static final String CLICK_VALUE = "click";

    private final KafkaTemplate<String, String> kafkaTemplate;

    public ClickController(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @GetMapping("/")
    public String showIndexPage() {
        return "index";
    }

    @PostMapping("/click")
    @ResponseBody
    public String handleClick() {
        kafkaTemplate.send(CLICKS_TOPIC, DEFAULT_USER, CLICK_VALUE);
        return "OK";
    }
}
