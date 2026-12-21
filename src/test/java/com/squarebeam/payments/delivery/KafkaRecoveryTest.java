package com.squarebeam.payments.delivery;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static com.squarebeam.payments.delivery.DeliveryProcess.Boundary.*;
import static org.junit.jupiter.api.Assertions.*;

class KafkaRecoveryTest {
    private static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    private static final KafkaContainer broker = new KafkaContainer("apache/kafka:4.4.0");
    private static final TopicPartition partition = new TopicPartition(Capture.TOPIC, 0);
    private static DriverManagerDataSource db;
    private static JdbcClient jdbc;
    private static Admin admin;
    private static DeliveryConfiguration config;

    @TempDir Path temp;
    private final Capture capture = new Capture(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
            4900, "USD", 1, 1, Capture.TYPE);
    private DefaultKafkaProducerFactory<String, String> factory;
    private OutboxPublisher publisher;
    private long startOffset;

    @BeforeAll static void start() throws Exception {
        postgres.start();
        broker.start();
        db = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Flyway.configure().dataSource(db).load().migrate();
        jdbc = JdbcClient.create(db);
        admin = Admin.create(Map.of("bootstrap.servers", broker.getBootstrapServers()));
        admin.createTopics(List.of(new NewTopic(Capture.TOPIC, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        config = new DeliveryConfiguration(broker.getBootstrapServers(), true, null);
    }

    @AfterAll static void stop() {
        if (admin != null) admin.close();
        broker.stop();
        postgres.stop();
    }

    @BeforeEach void setup() throws Exception {
        factory = config.producerFactory();
        publisher = config.publisher(jdbc, config.kafkaTemplate(factory), "acct_test");
        startOffset = endOffset();
        resetOffset();
        DeliveryFixture.seed(jdbc, capture, true);
    }

    @AfterEach void close() {
        if (factory != null) factory.destroy();
    }

    private long endOffset() throws Exception {
        return admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                .get(10, TimeUnit.SECONDS).offset();
    }

    private long committedOffset() throws Exception {
        return admin.listConsumerGroupOffsets(Capture.GROUP).partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS).get(partition).offset();
    }

    private void resetOffset() throws Exception {
        admin.alterConsumerGroupOffsets(Capture.GROUP, Map.of(partition, new OffsetAndMetadata(startOffset)))
                .all().get(15, TimeUnit.SECONDS);
        assertEquals(startOffset, committedOffset());
    }

    private void crash(DeliveryProcess.Boundary boundary, String expected) throws Exception {
        Path marker = temp.resolve("boundary");
        Path log = temp.resolve("child.log");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", classpath, DeliveryProcess.class.getName(), boundary.name(), marker.toString(),
                broker.getBootstrapServers(), postgres.getJdbcUrl(), postgres.getUsername());
        builder.environment().put("TEST_DB_PASSWORD", postgres.getPassword());
        var child = builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
            while (!Files.exists(marker) || Files.size(marker) < expected.length()) {
                if (!child.isAlive() || System.nanoTime() > deadline) {
                    fail("Child missed " + boundary + ": " + Files.readString(log));
                }
                Thread.sleep(50);
            }
            assertEquals(expected, Files.readString(marker));
            assertTrue(child.isAlive());
        } finally {
            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS));
        }
    }

    private boolean outbox(String condition) {
        return jdbc.sql("SELECT " + condition + " FROM outbox WHERE event_id = ?")
                .param(capture.eventId()).query(Boolean.class).single();
    }

    private void assertOneGrantPerLine() {
        assertEquals(1, jdbc.sql("SELECT count(*) FROM consumer_inbox WHERE consumer_name = ? AND event_id = ?")
                .params(Capture.GROUP, capture.eventId()).query(Integer.class).single());
        assertEquals(1, jdbc.sql("SELECT count(*) FROM fulfillments WHERE order_id = ? AND payment_id = ? AND status = 'FULFILLED'")
                .params(capture.orderId(), capture.paymentId()).query(Integer.class).single());
        assertEquals(List.of(1, 2), jdbc.sql("""
                SELECT line_number FROM entitlements WHERE order_id = ? AND revoked_at IS NULL ORDER BY line_number
                """).param(capture.orderId()).query(Integer.class).list());
        assertEquals(0, jdbc.sql("SELECT count(*) FROM delivery_failures WHERE event_id = ?")
                .param(capture.eventId()).query(Integer.class).single());
    }

    private void consume(int records) throws Exception {
        var received = new LinkedBlockingQueue<ConsumerRecord<String, String>>();
        var listener = DeliveryProcess.listener(config, db, received::add);
        listener.start();
        try {
            for (int i = 0; i < records; i++) {
                var record = received.poll(15, TimeUnit.SECONDS);
                assertNotNull(record, "No delivery for offset " + (startOffset + i));
                assertEquals(startOffset + i, record.offset());
                assertEquals(capture.orderId().toString(), record.key());
                assertEquals(capture, Capture.decode(record.key(), record.value()));
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (committedOffset() < startOffset + records && System.nanoTime() < deadline) Thread.sleep(50);
            assertEquals(startOffset + records, committedOffset());
        } finally {
            listener.stop();
        }
        assertOneGrantPerLine();
    }

    @Test void publisherCrashAfterBrokerAckReplaysTheSameEventAfterLeaseExpiry() throws Exception {
        crash(AFTER_SEND, capture.eventId().toString());
        assertEquals(startOffset + 1, endOffset());
        assertTrue(outbox("published_at IS NULL AND lease_token IS NOT NULL AND attempts = 1"));
        assertNull(publisher.claim(), "A replacement must respect the first publisher's lease");
        jdbc.sql("UPDATE outbox SET lease_until = now() WHERE event_id = ?").param(capture.eventId()).update();
        publisher.publish();
        assertTrue(outbox("published_at IS NOT NULL AND lease_token IS NULL AND attempts = 2"));
        assertEquals(startOffset + 2, endOffset());
        consume(2);
    }

    @Test void consumerCrashAfterDatabaseCommitRedeliversBeforeOffsetCommit() throws Exception {
        publisher.publish();
        assertTrue(outbox("published_at IS NOT NULL"));
        crash(AFTER_FULFILLMENT, Long.toString(startOffset));
        assertOneGrantPerLine();
        assertEquals(startOffset, committedOffset());
        consume(1);
        assertEquals(startOffset + 1, endOffset());
    }

    @Test void operatorRewindReplaysOriginalOffsetsWithoutRegranting() throws Exception {
        publisher.publish();
        consume(1);
        resetOffset();
        consume(1);
        assertEquals(startOffset + 1, endOffset());
        assertTrue(outbox("attempts = 1 AND published_at IS NOT NULL"));
    }

    private void publishDuringOutage() {
        var docker = broker.getDockerClient();
        docker.pauseContainerCmd(broker.getContainerId()).exec();
        try {
            publisher.publish();
            assertTrue(outbox("published_at IS NULL AND lease_token IS NULL AND lease_until IS NULL"));
            assertEquals(0, jdbc.sql("SELECT count(*) FROM consumer_inbox WHERE event_id = ?")
                    .param(capture.eventId()).query(Integer.class).single());
            assertEquals(0, jdbc.sql("SELECT count(*) FROM fulfillments WHERE order_id = ?")
                    .param(capture.orderId()).query(Integer.class).single());
        } finally {
            docker.unpauseContainerCmd(broker.getContainerId()).exec();
        }
    }

    @Test void unavailableBrokerPreservesUnpublishedCaptureUntilRetry() throws Exception {
        publishDuringOutage();
        assertTrue(outbox("failed_at IS NULL AND attempts = 1 AND next_attempt_at > created_at"));
        assertEquals(startOffset, endOffset());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!outbox("published_at IS NOT NULL") && System.nanoTime() < deadline) {
            publisher.publish();
            Thread.sleep(100);
        }
        assertTrue(outbox("published_at IS NOT NULL AND failed_at IS NULL AND attempts >= 2"));
        assertEquals(startOffset + 1, endOffset());
        consume(1);
    }

    // Requeue the original outbox row with the same guard used by the operator recovery procedure.
    private int requeue() {
        return jdbc.sql("""
                UPDATE outbox e SET failed_at = NULL, published_at = NULL, attempts = 0, next_attempt_at = now()
                WHERE e.event_id = ? AND e.lease_token IS NULL AND e.type = ?
                  AND NOT EXISTS (SELECT 1 FROM consumer_inbox i
                                  WHERE i.consumer_name = ? AND i.event_id = e.event_id)
                """).params(capture.eventId(), Capture.TYPE, Capture.GROUP).update();
    }

    @Test void exhaustedRetriesRequireExplicitReplayAndCannotRequeueAfterFulfillment() throws Exception {
        // Skip the earlier backoff intervals and fail the final send against the paused broker.
        jdbc.sql("UPDATE outbox SET attempts = 9 WHERE event_id = ?").param(capture.eventId()).update();
        publishDuringOutage();
        assertTrue(outbox("failed_at IS NOT NULL AND attempts = 10"));
        jdbc.sql("UPDATE outbox SET next_attempt_at = now() WHERE event_id = ?").param(capture.eventId()).update();
        assertNull(publisher.claim(), "Parked events must stay parked even when their retry time passes");
        assertEquals(startOffset, endOffset());
        assertEquals(1, requeue());
        publisher.publish();
        assertTrue(outbox("published_at IS NOT NULL AND failed_at IS NULL AND attempts = 1"));
        consume(1);
        assertEquals(0, requeue());
        assertEquals(startOffset + 1, endOffset());
    }
}
