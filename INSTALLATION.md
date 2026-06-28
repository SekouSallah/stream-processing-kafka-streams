# Guide d'installation et d'exécution

## Prérequis

- Java 17+
- Apache Kafka (via Docker)
- Maven 3.8+
- Docker Desktop

---

## 1. Démarrage de l'infrastructure Kafka

```bash
docker-compose -f docker/docker-compose.yml up -d
```

Vérifier que le broker est opérationnel :

```bash
docker logs brokerkafka
```

---

## 2. Compilation du projet

```bash
mvn clean package -DskipTests
```

---

## 3. Création des topics

### Exercice 1 — Topics

```bash
kafka-topics.sh --create \
  --topic text-input \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

kafka-topics.sh --create \
  --topic text-clean \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

kafka-topics.sh --create \
  --topic text-dead-letter \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### Exercice 2 — Topics

```bash
kafka-topics.sh --create \
  --topic weather-data \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

kafka-topics.sh --create \
  --topic station-averages \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### Exercice 3 — Topics

```bash
kafka-topics.sh --create \
  --topic clicks \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1

kafka-topics.sh --create \
  --topic click-counts \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

---

## 4. Exécution des applications

### Exercice 1 — Text Cleaner

```bash
# Lancer l'application Streams
mvn exec:java -Dexec.mainClass="dev.sekousow.kafkastreams.exercice1.TextCleanerApp"

# Dans un autre terminal — producer
kafka-console-producer.sh \
  --topic text-input \
  --bootstrap-server localhost:9092

# Dans un autre terminal — consumer (messages valides)
kafka-console-consumer.sh \
  --topic text-clean \
  --from-beginning \
  --bootstrap-server localhost:9092

# Dans un autre terminal — consumer (messages rejetés)
kafka-console-consumer.sh \
  --topic text-dead-letter \
  --from-beginning \
  --bootstrap-server localhost:9092
```

### Exercice 2 — Weather Analyzer

```bash
# Lancer l'application Streams (crée les topics automatiquement)
mvn exec:java -Dexec.mainClass="dev.sekousow.kafkastreams.exercice2.WeatherAnalyzerApp"

# Dans un autre terminal — producer
kafka-console-producer.sh \
  --topic weather-data \
  --bootstrap-server localhost:9092

# Dans un autre terminal — consumer
kafka-console-consumer.sh \
  --topic station-averages \
  --from-beginning \
  --bootstrap-server localhost:9092

# Métriques Prometheus
curl http://localhost:1234/metrics
```

### Exercice 3 — Click Stream Analytics

```bash
# Terminal 1 — Producer Web (port 8082)
mvn spring-boot:run \
  -Dspring-boot.run.main-class="dev.sekousow.kafkastreams.exercice3.producer.ClickProducerApp"

# Terminal 2 — Streams App
mvn exec:java -Dexec.mainClass="dev.sekousow.kafkastreams.exercice3.streams.ClickStreamsApp"

# Terminal 3 — Consumer REST (port 8083)
mvn spring-boot:run \
  -Dspring-boot.run.main-class="dev.sekousow.kafkastreams.exercice3.consumer.ClickConsumerApp"
```

---

## 5. Test de l'API REST (Exercice 3)

```bash
curl http://localhost:8083/clicks/count
```

Réponse attendue :

```json
{"totalClicks": 44}
```

---

## 6. Arrêt de l'infrastructure

```bash
docker-compose -f docker/docker-compose.yml down
```
