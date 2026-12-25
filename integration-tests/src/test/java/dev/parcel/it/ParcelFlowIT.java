package dev.parcel.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.parcel.common.Topics;
import dev.parcel.order.OrderApplication;
import dev.parcel.tracking.TrackingApplication;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

/**
 * Starts order-service and tracking-service in one JVM, each with its own database,
 * sharing one Kafka broker, and drives them through their HTTP APIs.
 */
class ParcelFlowIT {
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16")
            .withUsername("parcel")
            .withPassword("parcel")
            .withCopyFileToContainer(MountableFile.forHostPath(Path.of("../docker/init.sql")),
                    "/docker-entrypoint-initdb.d/init.sql");
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");

    static final HttpClient http = HttpClient.newHttpClient();
    static final ObjectMapper json = new ObjectMapper();

    static ConfigurableApplicationContext orderApp;
    static ConfigurableApplicationContext trackingApp;
    static String orderUrl;
    static String trackingUrl;

    @BeforeAll
    static void start() {
        postgres.start();
        kafka.start();
        orderApp = run(OrderApplication.application());
        trackingApp = run(TrackingApplication.application());
        orderUrl = "http://localhost:" + orderApp.getEnvironment().getProperty("local.server.port");
        trackingUrl = "http://localhost:" + trackingApp.getEnvironment().getProperty("local.server.port");
    }

    static ConfigurableApplicationContext run(SpringApplication app) {
        return app.run(
                "--server.port=0",
                "--DB_HOST=" + postgres.getHost(),
                "--DB_PORT=" + postgres.getMappedPort(5432),
                "--KAFKA_BOOTSTRAP=" + kafka.getBootstrapServers());
    }

    @AfterAll
    static void stop() {
        if (trackingApp != null) trackingApp.close();
        if (orderApp != null) orderApp.close();
        kafka.stop();
        postgres.stop();
    }

    @Test
    void orderCreatesParcelInTracking() throws Exception {
        UUID parcelId = createOrder();

        JsonNode parcel = awaitParcel(parcelId, p -> p.path("status").asText().equals("CREATED"));
        assertThat(parcel.path("history")).isEmpty();
    }

    @Test
    void duplicateScanIsRecordedOnce() throws Exception {
        UUID parcelId = createOrder();
        awaitParcel(parcelId, p -> true);

        String scan = scanJson(UUID.randomUUID(), parcelId, "PICKED_UP", "Uppsala", Instant.now().minusSeconds(60));
        post(trackingUrl + "/scans", scan, 202);
        post(trackingUrl + "/scans", scan, 202);
        // Same partition as the duplicates, so once this one shows up both duplicates were handled.
        post(trackingUrl + "/scans", scanJson(UUID.randomUUID(), parcelId, "IN_TRANSIT", "Arlanda", Instant.now()), 202);

        JsonNode parcel = awaitParcel(parcelId, p -> p.path("status").asText().equals("IN_TRANSIT"));
        assertThat(statuses(parcel)).containsExactly("PICKED_UP", "IN_TRANSIT");
    }

    @Test
    void olderScanDoesNotOverwriteNewerStatus() throws Exception {
        UUID parcelId = createOrder();
        awaitParcel(parcelId, p -> true);
        Instant now = Instant.now();

        post(trackingUrl + "/scans", scanJson(null, parcelId, "OUT_FOR_DELIVERY", "Stockholm", now), 202);
        post(trackingUrl + "/scans", scanJson(null, parcelId, "IN_TRANSIT", "Marsta", now.minusSeconds(3600)), 202);

        JsonNode parcel = awaitParcel(parcelId, p -> p.path("history").size() == 2);
        assertThat(parcel.path("status").asText()).isEqualTo("OUT_FOR_DELIVERY");
        assertThat(statuses(parcel)).containsExactly("IN_TRANSIT", "OUT_FOR_DELIVERY");
    }

    @Test
    void deliveredIsFinalEvenForNewerScans() throws Exception {
        UUID parcelId = createOrder();
        awaitParcel(parcelId, p -> true);
        Instant now = Instant.now();

        post(trackingUrl + "/scans", scanJson(null, parcelId, "DELIVERED", "Stockholm", now), 202);
        post(trackingUrl + "/scans", scanJson(null, parcelId, "IN_TRANSIT", "Marsta", now.plusSeconds(60)), 202);
        post(trackingUrl + "/scans", scanJson(null, parcelId, "IN_TRANSIT", "Marsta", Instant.parse("2020-01-01T00:00:00Z")), 202);

        JsonNode parcel = awaitParcel(parcelId, p -> p.path("history").size() == 3);
        assertThat(parcel.path("status").asText()).isEqualTo("DELIVERED");
    }

    @Test
    void scanForUnknownParcelGoesToDeadLetterTopic() throws Exception {
        UUID unknown = UUID.randomUUID();
        post(trackingUrl + "/scans", scanJson(null, unknown, "PICKED_UP", "Nowhere", Instant.now()), 202);

        ConsumerRecord<String, String> dead = awaitRecord(Topics.SCANS + ".DLT", unknown.toString(), Duration.ofSeconds(60));
        assertThat(json.readTree(dead.value()).path("parcelId").asText()).isEqualTo(unknown.toString());
        assertThat(dead.headers().lastHeader("kafka_dlt-exception-message")).isNotNull();

        // The failed scan left nothing behind.
        assertThat(get(trackingUrl + "/parcels/" + unknown).statusCode()).isEqualTo(404);
    }

    // helpers

    UUID createOrder() throws Exception {
        var response = post(orderUrl + "/orders",
                "{\"customerEmail\":\"anna@example.com\",\"destination\":\"Stockholm\"}", 201);
        return UUID.fromString(json.readTree(response.body()).path("parcelId").asText());
    }

    static String scanJson(UUID scanId, UUID parcelId, String status, String location, Instant at) throws Exception {
        var body = new java.util.LinkedHashMap<String, Object>();
        if (scanId != null) body.put("scanId", scanId.toString());
        body.put("parcelId", parcelId.toString());
        body.put("status", status);
        body.put("location", location);
        body.put("occurredAt", at.toString());
        return json.writeValueAsString(body);
    }

    JsonNode awaitParcel(UUID id, java.util.function.Predicate<JsonNode> condition) {
        JsonNode[] found = new JsonNode[1];
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200)).until(() -> {
            var response = get(trackingUrl + "/parcels/" + id);
            if (response.statusCode() != 200) return false;
            found[0] = json.readTree(response.body());
            return condition.test(found[0]);
        });
        return found[0];
    }

    static List<String> statuses(JsonNode parcel) {
        var result = new ArrayList<String>();
        parcel.path("history").forEach(s -> result.add(s.path("status").asText()));
        return result;
    }

    static ConsumerRecord<String, String> awaitRecord(String topic, String key, Duration timeout) {
        var props = new Properties();
        props.putAll(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()));
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plus(timeout);
            while (Instant.now().isBefore(deadline)) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(record.key())) return record;
                }
            }
        }
        throw new AssertionError("No record with key " + key + " on " + topic + " within " + timeout);
    }

    static HttpResponse<String> post(String url, String body, int expectedStatus) throws Exception {
        var response = http.send(HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("POST %s -> %s", url, response.body()).isEqualTo(expectedStatus);
        return response;
    }

    static HttpResponse<String> get(String url) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }
}
