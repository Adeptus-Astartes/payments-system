package com.squarebeam.payments.delivery;

import com.squarebeam.payments.provider.PaymentProvider;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

// Started only by KafkaRecoveryTest. The parent kills this JVM while the acknowledgment is paused.
final class DeliveryProcess {
    enum Boundary { AFTER_SEND, AFTER_FULFILLMENT }

    static MessageListenerContainer listener(DeliveryConfiguration config, DataSource db,
                                             Consumer<ConsumerRecord<String, String>> afterCommit) {
        var provider = DeliveryFixture.provider(id -> PaymentProvider.Status.CAPTURED);
        var tx = new TransactionTemplate(new DataSourceTransactionManager(db));
        var consumer = config.fulfillmentConsumer(JdbcClient.create(db), tx, provider, "acct_test");
        // Assign directly so a crashed process does not force a group session timeout in every test.
        var container = config.kafkaListenerContainerFactory(consumer)
                .createContainer(new TopicPartitionOffset(Capture.TOPIC, 0));
        container.getContainerProperties().setGroupId(Capture.GROUP);
        container.setupMessageListener((MessageListener<String, String>) record -> {
            consumer.receive(record);
            afterCommit.accept(record);
        });
        return container;
    }

    public static void main(String[] args) throws Exception {
        var boundary = Boundary.valueOf(args[0]);
        var marker = Path.of(args[1]);
        var config = new DeliveryConfiguration(args[2], true, null);
        var db = new DriverManagerDataSource(args[3], args[4], System.getenv("TEST_DB_PASSWORD"));
        switch (boundary) {
            case AFTER_SEND -> {
                var kafka = config.kafkaTemplate(config.producerFactory());
                new OutboxPublisher(JdbcClient.create(db), kafka, "acct_test") {
                    @Override void acknowledge(Claim job) {
                        pause(marker, job.eventId().toString());
                    }
                }.publish();
                throw new AssertionError("Publisher did not reach broker acknowledgment");
            }
            case AFTER_FULFILLMENT -> {
                var container = listener(config, db, record -> pause(marker, Long.toString(record.offset())));
                container.start();
                TimeUnit.SECONDS.sleep(60);
                container.stop();
            }
        }
    }

    private static void pause(Path marker, String value) {
        try {
            Files.writeString(marker, value);
            TimeUnit.SECONDS.sleep(60);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        throw new AssertionError("Parent did not terminate the child at the crash boundary");
    }
}
