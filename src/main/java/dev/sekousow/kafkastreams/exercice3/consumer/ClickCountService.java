package dev.sekousow.kafkastreams.exercice3.consumer;

import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

@Service
public class ClickCountService {

    private final AtomicLong totalClicks = new AtomicLong(0);

    public void updateCount(long newCount) {
        totalClicks.set(newCount);
    }

    public long getClickCount() {
        return totalClicks.get();
    }
}
