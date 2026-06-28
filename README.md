# Traitement de flux avec Kafka Streams

## Presentation du projet

Ce projet constitue la mise en œuvre du TP 5 du module Big Data. Il a pour objectif
le developpement d'applications de traitement de flux en temps reel avec la
bibliotheque **Kafka Streams** d'Apache Kafka. Trois exercices progressifs sont
realises :

1. **Nettoyage et validation de messages texte** — pipeline de nettoyage avec routage
   vers topics valide / rejete.
2. **Analyse de donnees meteorologiques** — filtrage, conversion et agregation avec
   exposition de metriques Prometheus.
3. **Comptage de clics** — architecture multi-applications Spring Boot avec producer
   web, streams de comptage et API REST.

Le module logiciel est identifie par le groupId `dev.sekousow` et l'artifactId
`stream-processing-kafka-streams`.

---

## Architecture technique

L'infrastructure repose sur un broker Kafka demarre via Docker Compose :

| Composant   | Image                              | Port |
|-------------|------------------------------------|------|
| Zookeeper   | `confluentinc/cp-zookeeper:7.5.0`  | 2181 |
| Kafka Broker| `apache/kafka:latest`              | 9092 |

Le fichier de deploiement se trouve dans `docker/docker-compose.yml`.

```bash
docker-compose -f docker/docker-compose.yml up -d
```

---

## Exercice 1 — Nettoyage et validation de messages texte

### Description

L'application `TextCleanerApp` est un programme Kafka Streams autonome (sans Spring
Boot) qui consomme des messages bruts depuis le topic `text-input`, les nettoie, les
valide, puis les route vers `text-clean` (messages valides) ou `text-dead-letter`
(messages rejetes).

### Topics Kafka

| Topic              | Role                              |
|--------------------|-----------------------------------|
| `text-input`       | Messages texte bruts              |
| `text-clean`       | Messages valides apres nettoyage  |
| `text-dead-letter` | Messages invalides ou rejetes     |

![Liste des topics Kafka — Exercice 1](images/exercice1-topics.png)

### Pipeline de traitement

1. `mapValues()` — suppression des espaces, normalisation, conversion en majuscules
2. `filter(isValid)` — validation selon les regles :
   - non null et non vide
   - longueur <= 100 caracteres
   - absence de mots interdits (`HACK`, `SPAM`, `XXX`)
3. Routage vers `text-clean` ou `text-dead-letter`

### Donnees de test

Messages envoyes via le producer console :

```
hello world
this is spam message
kafka streams
```

![Producer console — envoi vers text-input](images/exercice1-producer-input.png)

### Resultats

Le consumer sur `text-clean` affiche les messages valides transformes :

- `hello world` → `HELLO WORLD`
- `this is spam message` → rejete (contient `SPAM`)
- `kafka streams` → `KAFKA STREAMS`

![Consumer console — topic text-clean](images/exercice1-consumer-clean.png)

---

## Exercice 2 — Analyse de donnees meteorologiques

### Description

`WeatherAnalyzerApp` est une application Kafka Streams qui traite des mesures
meteorologiques au format CSV, filtre les temperatures elevees, convertit les unites,
aggrege par station et expose des metriques en temps reel via Prometheus.

### Topics Kafka

| Topic              | Role                                     |
|--------------------|------------------------------------------|
| `weather-data`     | Donnees meteorologiques brutes (CSV)     |
| `station-averages` | Moyennes calculees par station           |

Les topics sont crees automatiquement au demarrage via `AdminClient`.

### Pipeline de traitement

1. `mapValues(parse)` — extraction des champs `station`, `temperature`, `humidity`
2. `filter(temp > 30°C)` — conservation des releves > 30°C
3. `mapValues(convert)` — conversion Celsius → Fahrenheit : `F = (C × 9/5) + 32`
4. `selectKey(station)` — re-indexation par station
5. `groupByKey()` — regroupement
6. `aggregate()` — calcul des moyennes (temperature et humidite)
7. Publication vers `station-averages`

### Donnees de test

```
station1,35,70
station1,40,80
station2,32,60
station2,36,65
```

![Producer console — envoi des donnees meteo](images/exercice2-producer-weather.png)

### Verification des calculs

| Station  | Temperatures entreees | Apres conversion | Moy. Temp  | Humidites | Moy. Hum. |
|----------|-----------------------|------------------|------------|-----------|-----------|
| station1 | 35°C, 40°C            | 95.0°F, 104.0°F  | **99.5°F** | 70, 80    | **75.0%** |
| station2 | 32°C, 36°C            | 89.6°F, 96.8°F   | **93.2°F** | 60, 65    | **62.5%** |

### Resultats

![Consumer console — moyennes par station](images/exercice2-consumer-averages.png)

### Execution simultanee

![Vue globale — producer, streams, consumer et topics](images/exercice2-overview.png)

### Metriques Prometheus

Un serveur HTTP Prometheus est expose sur le port **1234** :

| Metrique                             | Type  | Description                           |
|--------------------------------------|-------|---------------------------------------|
| `weather_avg_temperature_fahrenheit` | Gauge | Temperature moyenne par station (°F)  |
| `weather_avg_humidity`               | Gauge | Humidite moyenne par station (%)      |

```bash
curl http://localhost:1234/metrics
```

---

## Exercice 3 — Comptage de clics avec Kafka Streams et Spring Boot

### Description

L'exercice 3 met en œuvre une architecture orientee evenements composee de trois
applications independantes :

1. **Producer Web** (Spring Boot, port 8082) — interface HTML avec bouton de clic
2. **Kafka Streams** (application autonome) — comptage des clics par utilisateur
3. **Consumer REST** (Spring Boot, port 8083) — API REST de consultation

### Architecture du flux

```
[Navigateur] → POST /click
      |
      v
[Producer :8082] → KafkaTemplate.send("clicks", "user1", "click")
      |
      v
[Topic: clicks]
      |
      v
[ClickStreamsApp] → groupByKey().count() → KTable<String, Long>
      |
      v
[Topic: click-counts]
      |
      v
[Consumer :8083] → @KafkaListener → ClickCountService
      |
      v
[GET /clicks/count] → {"totalClicks": N}
```

### Topics Kafka

| Topic          | Role                                |
|----------------|-------------------------------------|
| `clicks`       | Evenements de clic utilisateur      |
| `click-counts` | Compteurs publies par Kafka Streams |

![Liste des topics — Exercice 3](images/exercice3-topics-list.png)

![Creation des topics clicks et click-counts](images/exercice3-topics-creation.png)

### 1. Application Producer (port 8082)

L'application web expose une page avec un bouton. Chaque clic envoie un message
`"click"` avec la cle `"user1"` vers le topic `clicks`.

![Interface web du Producer](images/exercice3-web-interface.png)

### 2. Application Kafka Streams

L'application `ClickStreamsApp` consomme le topic `clicks`, applique une
agregation `groupByKey().count()` et publie les compteurs dans `click-counts`.

Le state store RocksDB est configure avec un `commit.interval.ms` de 1000 ms.

![Logs de demarrage — ClickStreamsApp](images/exercice3-streams-logs.png)

Messages recus dans le topic `clicks` :

![Consumer console — messages dans clicks](images/exercice3-consumer-clicks.png)

### 3. Application Consumer (port 8083)

Un `@KafkaListener` ecoute le topic `click-counts` et met a jour un `AtomicLong`
dans `ClickCountService`. Le controleur REST expose le total.

Compteurs publies dans `click-counts` :

![Consumer console — compteurs dans click-counts](images/exercice3-consumer-counts.png)

### API REST

```bash
curl http://localhost:8083/clicks/count
```

```json
{"totalClicks": 44}
```

![API REST — /clicks/count](images/exercice3-rest-api.png)

---

## Structure du projet

```
stream-processing-kafka-streams/
├── docker/
│   └── docker-compose.yml
├── images/
│   ├── ex1.1.png
│   ├── exercice1-topics.png
│   ├── exercice1-producer-input.png
│   ├── exercice1-consumer-clean.png
│   ├── exercice2-producer-weather.png
│   ├── exercice2-consumer-averages.png
│   ├── exercice2-overview.png
│   ├── exercice3-topics-list.png
│   ├── exercice3-topics-creation.png
│   ├── exercice3-consumer-clicks.png
│   ├── exercice3-web-interface.png
│   ├── exercice3-consumer-counts.png
│   ├── exercice3-rest-api.png
│   └── exercice3-streams-logs.png
├── pom.xml
├── README.md
├── INSTALLATION.md
└── src/main/
    ├── java/dev/sekousow/kafkastreams/
    │   ├── exercice1/
    │   │   └── TextCleanerApp.java
    │   ├── exercice2/
    │   │   └── WeatherAnalyzerApp.java
    │   └── exercice3/
    │       ├── producer/
    │       │   ├── ClickProducerApp.java
    │       │   └── ClickController.java
    │       ├── streams/
    │       │   └── ClickStreamsApp.java
    │       └── consumer/
    │           ├── ClickConsumerApp.java
    │           ├── ClickKafkaListener.java
    │           ├── ClickCountService.java
    │           └── ClickCountController.java
    └── resources/
        ├── application.properties
        ├── application-producer.properties
        ├── application-consumer.properties
        └── templates/
            └── index.html
```

---

## Technologies utilisees

| Technologie             | Version | Role                                           |
|-------------------------|---------|------------------------------------------------|
| Apache Kafka            | 3.9.1   | Broker de messages distribue                   |
| Kafka Streams           | 3.9.1   | Bibliotheque de traitement de flux             |
| Spring Boot             | 3.2.5   | Framework applicatif (Exercice 3)              |
| Thymeleaf               | —       | Moteur de templates HTML                       |
| Prometheus Java Client  | 0.16.0  | Exposition de metriques (Exercice 2)           |
| RocksDB                 | —       | State store persistant pour Kafka Streams      |
| Docker / Docker Compose | —       | Deploiement de l'infrastructure Kafka          |
| Java                    | 17      | Langage de developpement                       |
| Maven                   | —       | Gestion des dependances et build               |
