package io.github.saiakhilachowdary.txn.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.saiakhilachowdary.txn.common.NonRetryableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka entry point for the ledger.
 *
 * Failure handling:
 *  - Transient errors (DB briefly down, lock timeout) are retried on separate
 *    retry topics with exponential backoff, so one slow message doesn't block
 *    the main topic.
 *  - NonRetryableException (bad payload, unknown account) skips the retries.
 *  - After the last attempt the message lands on the dead-letter topic (DLT),
 *    where it is logged and its transaction marked FAILED.
 */
@Component
public class LedgerConsumer {

    private static final Logger log = LoggerFactory.getLogger(LedgerConsumer.class);

    private final LedgerService ledger;
    private final ObjectMapper mapper;
    private final AtomicLong deadLettered = new AtomicLong();

    public LedgerConsumer(LedgerService ledger, ObjectMapper mapper) {
        this.ledger = ledger;
        this.mapper = mapper;
    }

    @RetryableTopic(
            attempts = "${app.retry.attempts:4}",
            backoff = @Backoff(
                    delayExpression = "${app.retry.initial-backoff-ms:1000}",
                    multiplierExpression = "${app.retry.multiplier:2.0}"),
            exclude = NonRetryableException.class,
            traversingCauses = "true",
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            numPartitions = "3",
            replicationFactor = "1")
    @KafkaListener(topics = "${app.kafka.transactions-topic}")
    public void onTransactionCreated(String payload) {
        ledger.apply(parse(payload));
    }

    @DltHandler
    public void onDeadLetter(String payload,
                             @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) String error) {
        deadLettered.incrementAndGet();
        log.error("Event moved to dead-letter topic: error='{}' payload='{}'", error, payload);
        try {
            TransactionCreatedEvent event = mapper.readValue(payload, TransactionCreatedEvent.class);
            ledger.markDeadLettered(event.transactionId(), String.valueOf(error));
        } catch (JsonProcessingException e) {
            // Unparseable payload: nothing to mark, the log line is the record.
        }
    }

    public long deadLetteredCount() {
        return deadLettered.get();
    }

    private TransactionCreatedEvent parse(String payload) {
        try {
            return mapper.readValue(payload, TransactionCreatedEvent.class);
        } catch (JsonProcessingException e) {
            throw new NonRetryableException("malformed event payload", e);
        }
    }
}
