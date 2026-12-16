package io.github.saiakhilachowdary.txn.transaction;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.saiakhilachowdary.txn.account.AccountRepository;
import io.github.saiakhilachowdary.txn.common.IdempotencyConflictException;
import io.github.saiakhilachowdary.txn.common.NotFoundException;
import io.github.saiakhilachowdary.txn.messaging.TransactionCreatedEvent;
import io.github.saiakhilachowdary.txn.outbox.OutboxEvent;
import io.github.saiakhilachowdary.txn.outbox.OutboxRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/**
 * Accepts transfer requests. It never moves money itself: it records a
 * PENDING transaction plus an outbox event in one DB transaction, and the
 * ledger consumer applies it asynchronously.
 */
@Service
public class TransferService {

    public record SubmitResult(Transaction transaction, boolean replayed) {
    }

    private final TransactionRepository transactions;
    private final AccountRepository accounts;
    private final OutboxRepository outbox;
    private final ObjectMapper mapper;
    private final TransactionTemplate tx;
    private final String topic;

    public TransferService(TransactionRepository transactions,
                           AccountRepository accounts,
                           OutboxRepository outbox,
                           ObjectMapper mapper,
                           PlatformTransactionManager txManager,
                           @Value("${app.kafka.transactions-topic}") String topic) {
        this.transactions = transactions;
        this.accounts = accounts;
        this.outbox = outbox;
        this.mapper = mapper;
        this.tx = new TransactionTemplate(txManager);
        this.topic = topic;
    }

    public SubmitResult submit(String idempotencyKey, TransferRequest request) {
        if (request.fromAccount().equals(request.toAccount())) {
            throw new IllegalArgumentException("fromAccount and toAccount must differ");
        }
        String hash = requestHash(request);

        Optional<Transaction> existing = transactions.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            return replay(existing.get(), hash, idempotencyKey);
        }

        try {
            Transaction created = tx.execute(status -> create(idempotencyKey, hash, request));
            return new SubmitResult(created, false);
        } catch (DataIntegrityViolationException e) {
            // Two requests with the same key raced; the unique constraint let
            // exactly one insert win. Return the winner's result.
            Transaction winner = transactions.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> e);
            return replay(winner, hash, idempotencyKey);
        }
    }

    public Transaction get(UUID id) {
        return transactions.findById(id)
                .orElseThrow(() -> new NotFoundException("transaction " + id + " not found"));
    }

    private Transaction create(String idempotencyKey, String hash, TransferRequest request) {
        requireAccount(request.fromAccount());
        requireAccount(request.toAccount());

        Transaction txn = Transaction.pending(idempotencyKey, hash,
                request.fromAccount(), request.toAccount(), request.amount());
        transactions.saveAndFlush(txn);

        TransactionCreatedEvent event = new TransactionCreatedEvent(
                UUID.randomUUID(), txn.getId(), txn.getFromAccount(), txn.getToAccount(),
                txn.getAmount(), Instant.now());
        outbox.save(new OutboxEvent(event.eventId(), txn.getId(), TransactionCreatedEvent.TYPE,
                topic, txn.getFromAccount(), toJson(event)));
        return txn;
    }

    private SubmitResult replay(Transaction existing, String hash, String key) {
        if (!existing.getRequestHash().equals(hash)) {
            throw new IdempotencyConflictException(key);
        }
        return new SubmitResult(existing, true);
    }

    private void requireAccount(String id) {
        if (!accounts.existsById(id)) {
            throw new NotFoundException("account " + id + " not found");
        }
    }

    private String toJson(TransactionCreatedEvent event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("could not serialise event", e);
        }
    }

    static String requestHash(TransferRequest r) {
        String canonical = r.fromAccount() + "|" + r.toAccount() + "|"
                + r.amount().stripTrailingZeros().toPlainString();
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
