package company.vk.edu.distrib.compute.ddkudrin.urlshortener;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;

import company.vk.edu.distrib.compute.ddkudrin.moderation.DDKudrinEvents;
import company.vk.edu.distrib.compute.moderation.LinkCreatedEvent;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class DDKudrinModerationOutbox {
    private static final Logger LOG = LoggerFactory.getLogger(DDKudrinModerationOutbox.class);
    private static final Duration RETRY_DELAY = Duration.ofMillis(500);
    private final BlockingQueue<LinkCreatedEvent> pending = new LinkedBlockingQueue<>();

    void enqueue(LinkCreatedEvent event) {
        pending.add(event);
    }

    void sendPending(Producer<String, String> producer) {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                sendWithRetry(producer, pending.take());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sendWithRetry(Producer<String, String> producer, LinkCreatedEvent event)
        throws InterruptedException {
        var record = new ProducerRecord<>("links.created", event.id(), DDKudrinEvents.created(event));
        while (!Thread.currentThread().isInterrupted()) {
            try {
                producer.send(record).get();
                return;
            } catch (InterruptException e) {
                Thread.currentThread().interrupt();
            } catch (KafkaException | ExecutionException e) {
                if (LOG.isWarnEnabled()) {
                    LOG.warn("Cannot publish link {} for moderation, will retry", record.key(), e);
                }
                Thread.sleep(RETRY_DELAY);
            }
        }
    }
}
