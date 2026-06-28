package dev.sekousow.kafkastreams.exercice1;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;

public class TextCleanerApp {

    private static final String APPLICATION_ID = "text-cleaner-app";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String INPUT_TOPIC = "text-input";
    private static final String VALID_OUTPUT_TOPIC = "text-clean";
    private static final String DEAD_LETTER_TOPIC = "text-dead-letter";
    private static final int MAX_LENGTH = 100;

    private static final Set<String> FORBIDDEN_WORDS = new HashSet<>(
            Arrays.asList("HACK", "SPAM", "XXX")
    );

    public static void main(String[] args) {
        Properties props = configureProperties();
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> sourceStream = builder.stream(INPUT_TOPIC);

        KStream<String, String> cleanedStream = sourceStream
                .mapValues(TextCleanerApp::cleanMessage);

        cleanedStream
                .filter((key, value) -> isValid(value))
                .to(VALID_OUTPUT_TOPIC);

        cleanedStream
                .filter((key, value) -> !isValid(value))
                .to(DEAD_LETTER_TOPIC);

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    private static Properties configureProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        return props;
    }

    private static String cleanMessage(String value) {
        if (value == null) {
            return "";
        }
        return value.trim()
                .replaceAll("\\s+", " ")
                .toUpperCase();
    }

    private static boolean isValid(String value) {
        if (value == null || value.trim().isEmpty()) {
            return false;
        }
        if (value.length() > MAX_LENGTH) {
            return false;
        }
        for (String forbidden : FORBIDDEN_WORDS) {
            if (value.contains(forbidden)) {
                return false;
            }
        }
        return true;
    }
}
