package dev.sekousow.kafkastreams.exercice3.consumer;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/clicks")
public class ClickCountController {

    private final ClickCountService clickCountService;

    public ClickCountController(ClickCountService clickCountService) {
        this.clickCountService = clickCountService;
    }

    @GetMapping("/count")
    public Map<String, Long> getTotalClicks() {
        return Map.of("totalClicks", clickCountService.getClickCount());
    }

    @GetMapping("/test")
    public String healthCheck() {
        return "OK";
    }
}
