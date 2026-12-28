package company.vk.edu.distrib.compute.katyadoinikova.urlshortener;

import company.vk.edu.distrib.compute.Dao;
import company.vk.edu.distrib.compute.katyadoinikova.moderation.EventCodec;
import company.vk.edu.distrib.compute.moderation.LinkCreatedEvent;
import company.vk.edu.distrib.compute.moderation.ModerationResultEvent;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

final class KafkaLinkModeration implements AutoCloseable {
    private static final String CREATED_TOPIC = "links.created";
    private static final String MODERATED_TOPIC = "links.moderated";
    private static final System.Logger LOG = System.getLogger(KafkaLinkModeration.class.getName());

    private final Dao<String> links;
    private final Producer<String, String> producer;
    private final KafkaConsumer<String, String> consumer;
    private final Path outbox;
    @Nullable private Thread publisher;
    private final AtomicBoolean running = new AtomicBoolean();
    @Nullable private Thread listener;

    KafkaLinkModeration(String bootstrapServers, Dao<String> links, Path outbox) throws IOException {
        this.outbox = Files.createDirectories(outbox);
        this.links = links;
        producer = new KafkaProducer<>(producerProperties(bootstrapServers));
        consumer = new KafkaConsumer<>(consumerProperties(bootstrapServers));
    }

    void start() {
        consumer.subscribe(List.of(MODERATED_TOPIC));
        running.set(true);
        publisher = Thread.ofVirtual().name("link-events").start(this::publish);
        listener = Thread.ofVirtual().name("moderation-results").start(this::listen);
    }

    void created(String id, String url) throws IOException {
        String value = EventCodec.encodeCreated(new LinkCreatedEvent(id, url, Instant.now()));
        String name = UUID.randomUUID().toString();
        Path temporary = outbox.resolve(name + ".tmp");
        try {
            Files.writeString(temporary, value);
            Files.move(temporary, outbox.resolve(name + ".event"), StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private void publish() {
        try {
            while (running.get()) {
                try {
                    publishPending();
                    Thread.sleep(100);
                } catch (IOException | RuntimeException | ExecutionException e) {
                    LOG.log(System.Logger.Level.WARNING, "Unable to publish link event, retrying", e);
                    Thread.sleep(1000);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void publishPending() throws IOException, ExecutionException, InterruptedException {
        try (var pending = Files.newDirectoryStream(outbox, "*.event")) {
            for (Path path : pending) {
                if (!running.get()) {
                    return;
                }
                publishEvent(path);
            }
        }
    }

    private void publishEvent(Path path) throws IOException, ExecutionException, InterruptedException {
        String value = Files.readString(path);
        String id = EventCodec.decodeCreated(value).id();
        producer.send(new ProducerRecord<>(CREATED_TOPIC, id, value)).get();
        Files.delete(path);
    }

    private void listen() {
        try (KafkaConsumer<String, String> activeConsumer = consumer) {
            while (running.get()) {
                try {
                    for (ConsumerRecord<String, String> record : activeConsumer.poll(Duration.ofMillis(200))) {
                        apply(record);
                    }
                } catch (WakeupException e) {
                    if (running.get()) {
                        throw e;
                    }
                }
            }
        }
    }

    private void apply(ConsumerRecord<String, String> record) {
        try {
            ModerationResultEvent result = EventCodec.decodeResult(record.value());
            if (record.key().equals(result.id()) && !result.passed()) {
                links.delete(result.id());
            }
        } catch (IOException | RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "Unable to apply moderation result", e);
        }
    }

    @Override
    public void close() {
        running.set(false);
        consumer.wakeup();
        Thread currentListener = listener;
        if (currentListener != null) {
            try {
                currentListener.join(Duration.ofSeconds(2));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        Thread currentPublisher = publisher;
        if (currentPublisher != null) {
            currentPublisher.interrupt();
            try {
                currentPublisher.join(Duration.ofSeconds(3));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        producer.close(Duration.ofMillis(200));
    }

    private static Properties producerProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 5000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000);
        return props;
    }

    private static Properties consumerProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "katyadoinikova-shortener-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }
}
