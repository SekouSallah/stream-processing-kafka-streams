package dev.sekousow.kafkastreams.exercice3.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ClickKafkaListener {

    private static final String CLICK_COUNTS_TOPIC = "click-counts";
    private static final String CONSUMER_GROUP_ID = "click-consumer-group";

    private final ClickCountService clickCountService;

    public ClickKafkaListener(ClickCountService clickCountService) {
        this.clickCountService = clickCountService;
    }

    @KafkaListener(topics = CLICK_COUNTS_TOPIC, groupId = CONSUMER_GROUP_ID)
    public void onMessageReceived(ConsumerRecord<String, String> record) {
        try {
            long clickCount = Long.parseLong(record.value());
            clickCountService.updateCount(clickCount);
            System.out.println("Clics recus - cle: " + record.key()
                    + ", total: " + clickCount);
        } catch (NumberFormatException e) {
            System.err.println("Valeur invalide recue: " + record.value());
        }
    }
}
