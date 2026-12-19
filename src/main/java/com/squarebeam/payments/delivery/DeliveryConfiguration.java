package com.squarebeam.payments.delivery;

import com.squarebeam.payments.provider.PaymentProvider;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.BackOffExecution;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

@Configuration(proxyBeanMethods = false)
@EnableKafka
@EnableScheduling
@ConditionalOnProperty(name = "payments.delivery.enabled", havingValue = "true")
class DeliveryConfiguration {
    private final Map<String, Object> common = new HashMap<>();

    DeliveryConfiguration(@Value("${spring.kafka.bootstrap-servers}") String brokers,
                          @Value("${payments.delivery.local}") boolean local, Environment env) {
        common.put("bootstrap.servers", brokers);
        if (local) {
            if (!brokers.matches("(localhost|127\\.0\\.0\\.1):[0-9]+")) {
                throw new IllegalArgumentException("Local Kafka requires a loopback broker");
            }
        } else {
            common.put("security.protocol", "SSL");
            common.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, env.getRequiredProperty("PAYMENTS_KAFKA_KEYSTORE"));
            common.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, env.getRequiredProperty("PAYMENTS_KAFKA_KEYSTORE_PASSWORD"));
            common.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, env.getRequiredProperty("PAYMENTS_KAFKA_KEY_PASSWORD"));
            common.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, env.getRequiredProperty("PAYMENTS_KAFKA_TRUSTSTORE"));
            common.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, env.getRequiredProperty("PAYMENTS_KAFKA_TRUSTSTORE_PASSWORD"));
        }
    }

    @Bean
    DefaultKafkaProducerFactory<String, String> producerFactory() {
        var config = new HashMap<>(common);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 20000);
        return new DefaultKafkaProducerFactory<>(config, new StringSerializer(), new StringSerializer());
    }

    @Bean
    KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> factory) {
        return new KafkaTemplate<>(factory);
    }

    @Bean
    OutboxPublisher publisher(JdbcClient jdbc, KafkaTemplate<String, String> kafka,
                              @Value("${payments.sandbox.account}") String account) {
        return new OutboxPublisher(jdbc, kafka, account);
    }

    @Bean
    DeliveryMonitor deliveryMonitor(JdbcClient jdbc, TransactionTemplate tx, PaymentProvider provider,
                                    @Value("${payments.sandbox.account}") String account,
                                    KafkaListenerEndpointRegistry registry) {
        return new DeliveryMonitor(jdbc, tx, provider, account, registry);
    }

    @Bean
    FulfillmentConsumer fulfillmentConsumer(JdbcClient jdbc, TransactionTemplate tx, PaymentProvider provider,
                                             @Value("${payments.sandbox.account}") String account) {
        return new FulfillmentConsumer(jdbc, tx, provider, account);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(FulfillmentConsumer listener) {
        var config = new HashMap<>(common);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5);
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new StringDeserializer()));
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        var errors = new DefaultErrorHandler(listener::deadLetter, () -> new BackOffExecution() {
            int attempt;
            @Override public long nextBackOff() {
                if (attempt == 5) return STOP;
                long base = 250L << attempt++;
                return ThreadLocalRandom.current().nextLong(base, 2 * base);
            }
        });
        errors.addNotRetryableExceptions(Capture.Invalid.class);
        factory.setCommonErrorHandler(errors);
        return factory;
    }
}
