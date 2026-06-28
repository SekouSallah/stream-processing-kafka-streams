package dev.sekousow.kafkastreams.exercice2;

import io.prometheus.client.Gauge;
import io.prometheus.client.exporter.HTTPServer;
import io.prometheus.client.hotspot.DefaultExports;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class WeatherAnalyzerApp {

    private static final String APPLICATION_ID = "weather-analyzer-final";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String INPUT_TOPIC = "weather-data";
    private static final String OUTPUT_TOPIC = "station-averages";
    private static final int PROMETHEUS_PORT = 1234;
    private static final double TEMPERATURE_THRESHOLD = 30.0;

    private static final Gauge AVG_TEMP_GAUGE = Gauge.build()
            .name("weather_avg_temperature_fahrenheit")
            .help("Temperature moyenne par station en Fahrenheit")
            .labelNames("station")
            .register();

    private static final Gauge AVG_HUMIDITY_GAUGE = Gauge.build()
            .name("weather_avg_humidity")
            .help("Humidite moyenne par station")
            .labelNames("station")
            .register();

    public static void main(String[] args) throws Exception {
        createTopicsIfNeeded();

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put("auto.offset.reset", "earliest");

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> source = builder.stream(INPUT_TOPIC);

        KStream<String, WeatherData> parsed = source
                .mapValues(WeatherAnalyzerApp::parseWeatherData)
                .filter((key, value) -> value != null);

        KStream<String, WeatherData> filtered = parsed
                .filter((key, value) -> value.temperature > TEMPERATURE_THRESHOLD);

        KStream<String, WeatherData> processed = filtered
                .mapValues(weather -> new WeatherData(
                        weather.station,
                        celsiusToFahrenheit(weather.temperature),
                        weather.humidity
                ))
                .selectKey((key, weather) -> weather.station);

        KGroupedStream<String, WeatherData> grouped = processed
                .groupByKey(Grouped.with(Serdes.String(), new WeatherDataSerde()));

        KTable<String, StationAggregate> resultTable = grouped.aggregate(
                StationAggregate::new,
                (station, weather, aggregate) -> {
                    aggregate.add(weather.temperature, weather.humidity);

                    AVG_TEMP_GAUGE.labels(station).set(aggregate.getAverageTemperature());
                    AVG_HUMIDITY_GAUGE.labels(station).set(aggregate.getAverageHumidity());

                    return aggregate;
                },
                Materialized.with(Serdes.String(), new StationAggregateSerde())
        );

        resultTable.toStream()
                .mapValues((key, aggregate) ->
                        key + " : Temp moyenne = " +
                                String.format("%.1f", aggregate.getAverageTemperature()) +
                                " F, Humidite = " +
                                String.format("%.1f", aggregate.getAverageHumidity()) + " %"
                )
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        DefaultExports.initialize();
        HTTPServer prometheusServer = new HTTPServer(PROMETHEUS_PORT);

        CountDownLatch shutdownLatch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            prometheusServer.stop();
            shutdownLatch.countDown();
        }));

        try {
            streams.start();
            System.out.println("Weather Analyzer demarre sur le port " + PROMETHEUS_PORT);
            shutdownLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static WeatherData parseWeatherData(String value) {
        try {
            String[] parts = value.split(",");
            if (parts.length != 3) {
                return null;
            }
            return new WeatherData(
                    parts[0].trim(),
                    Double.parseDouble(parts[1].trim()),
                    Double.parseDouble(parts[2].trim())
            );
        } catch (NumberFormatException e) {
            System.err.println("Message mal forme ignore : " + value);
            return null;
        }
    }

    private static double celsiusToFahrenheit(double celsius) {
        return (celsius * 9.0 / 5.0) + 32.0;
    }

    private static void createTopicsIfNeeded() {
        Properties props = new Properties();
        props.put("bootstrap.servers", BOOTSTRAP_SERVERS);

        try (AdminClient adminClient = AdminClient.create(props)) {
            adminClient.createTopics(List.of(
                    new NewTopic(INPUT_TOPIC, 1, (short) 1),
                    new NewTopic(OUTPUT_TOPIC, 1, (short) 1)
            ));
        } catch (Exception ignored) {
        }
    }

    static class WeatherData {
        final String station;
        final double temperature;
        final double humidity;

        WeatherData(String station, double temperature, double humidity) {
            this.station = station;
            this.temperature = temperature;
            this.humidity = humidity;
        }
    }

    static class StationAggregate {
        private double temperatureSum = 0.0;
        private double humiditySum = 0.0;
        private long count = 0;

        void add(double temperature, double humidity) {
            this.temperatureSum += temperature;
            this.humiditySum += humidity;
            this.count++;
        }

        double getAverageTemperature() {
            return count == 0 ? 0.0 : temperatureSum / count;
        }

        double getAverageHumidity() {
            return count == 0 ? 0.0 : humiditySum / count;
        }
    }

    static class WeatherDataSerde implements Serde<WeatherData> {

        public Serializer<WeatherData> serializer() {
            return (topic, data) -> (data.station + "," + data.temperature + "," + data.humidity)
                    .getBytes(StandardCharsets.UTF_8);
        }

        public Deserializer<WeatherData> deserializer() {
            return (topic, bytes) -> {
                try {
                    String[] parts = new String(bytes, StandardCharsets.UTF_8).split(",");
                    return new WeatherData(
                            parts[0],
                            Double.parseDouble(parts[1]),
                            Double.parseDouble(parts[2])
                    );
                } catch (Exception e) {
                    return null;
                }
            };
        }

        public void configure(Map<String, ?> configs, boolean isKey) {}
        public void close() {}
    }

    static class StationAggregateSerde implements Serde<StationAggregate> {
        public Serializer<StationAggregate> serializer() {
            return (topic, data) -> (data.temperatureSum + "," + data.humiditySum + "," + data.count)
                    .getBytes(StandardCharsets.UTF_8);
        }

        public Deserializer<StationAggregate> deserializer() {
            return (topic, bytes) -> {
                try {
                    String[] parts = new String(bytes, StandardCharsets.UTF_8).split(",");
                    StationAggregate aggregate = new StationAggregate();
                    aggregate.temperatureSum = Double.parseDouble(parts[0]);
                    aggregate.humiditySum = Double.parseDouble(parts[1]);
                    aggregate.count = Long.parseLong(parts[2]);
                    return aggregate;
                } catch (Exception e) {
                    return null;
                }
            };
        }

        public void configure(Map<String, ?> configs, boolean isKey) {}
        public void close() {}
    }
}
