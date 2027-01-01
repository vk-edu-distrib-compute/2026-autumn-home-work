package company.vk.edu.distrib.compute.virogg.urlshortener.links;

import java.io.IOException;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import company.vk.edu.distrib.compute.moderation.LinkCreatedEvent;
import company.vk.edu.distrib.compute.moderation.ModerationResultEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class LinkModeration implements AutoCloseable {
    private static final Duration RETRY_DELAY = Duration.ofMillis(100);
    private static final Logger log = LoggerFactory.getLogger(LinkModeration.class);

    private final String bootstrapServers;
    private final PersistentDao pending;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();

    LinkModeration(String bootstrapServers, Path dataDir) throws IOException {
        this.bootstrapServers = bootstrapServers;
        pending = new PersistentDao(dataDir, "moderation.log");
    }

    void start(LinksHandler links) {
        workers.execute(this::sendCreated);
        String group = "virogg-shortener-" + UUID.randomUUID();
        workers.execute(() -> ModerationKafka.consume(bootstrapServers, group, ModerationKafka.MODERATED,
                record -> applyResult(links, record)));
    }

    void publish(LinkCreatedEvent event) throws IOException {
        pending.upsert(event.id(), ModerationKafka.createdValue(event));
    }

    @SuppressWarnings("PMD.UseTryWithResources") // Kafka default producer close has no deadline
    private void sendCreated() {
        try {
            KafkaProducer<byte[], byte[]> producer = ModerationKafka.producer(bootstrapServers);
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    for (var event : pending.snapshot().entrySet()) {
                        if (Thread.currentThread().isInterrupted()) {
                            return;
                        }
                        send(producer, event.getKey(), event.getValue());
                    }
                    Thread.sleep(RETRY_DELAY);
                }
            } finally {
                ModerationKafka.close(producer);
            }
        } catch (InterruptedException | InterruptException expected) {
            Thread.currentThread().interrupt();
        } catch (KafkaException e) {
            log.warn("Link creation publisher stopped", e);
        }
    }

    private void send(KafkaProducer<byte[], byte[]> producer, String id, String value)
            throws InterruptedException {
        try {
            producer.send(ModerationKafka.created(id, value)).get();
            pending.delete(id);
        } catch (InterruptException expected) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | KafkaException | IOException e) {
            if (log.isWarnEnabled()) {
                log.warn("Will retry moderation event for link {}", id, e);
            }
        }
    }

    private static void applyResult(LinksHandler links, ConsumerRecord<byte[], byte[]> record) throws IOException {
        ModerationResultEvent result;
        try {
            result = ModerationKafka.readModerated(record);
        } catch (IllegalArgumentException | DateTimeException e) {
            if (log.isWarnEnabled()) {
                log.warn("Ignoring invalid moderation result at offset {}", record.offset(), e);
            }
            return;
        }
        if (!result.passed()) {
            links.remove(result.id());
        }
    }

    @Override
    public void close() throws IOException {
        workers.shutdownNow();
        workers.close();
        pending.close();
    }
}
