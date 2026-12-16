package io.github.saiakhilachowdary.txn.transaction;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "transactions")
public class Transaction {

    @Id
    private UUID id;

    @Column(name = "idempotency_key", nullable = false, unique = true)
    private String idempotencyKey;

    @Column(name = "request_hash", nullable = false)
    private String requestHash;

    @Column(name = "from_account", nullable = false)
    private String fromAccount;

    @Column(name = "to_account", nullable = false)
    private String toAccount;

    @Column(nullable = false)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private TransactionStatus status;

    @Column(name = "failure_reason")
    private String failureReason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Transaction() {
    }

    public static Transaction pending(String idempotencyKey, String requestHash,
                                      String fromAccount, String toAccount, BigDecimal amount) {
        Transaction t = new Transaction();
        t.id = UUID.randomUUID();
        t.idempotencyKey = idempotencyKey;
        t.requestHash = requestHash;
        t.fromAccount = fromAccount;
        t.toAccount = toAccount;
        t.amount = amount;
        t.status = TransactionStatus.PENDING;
        t.createdAt = Instant.now();
        t.updatedAt = t.createdAt;
        return t;
    }

    public boolean isPending() {
        return status == TransactionStatus.PENDING;
    }

    public void complete() {
        status = TransactionStatus.COMPLETED;
        failureReason = null;
        updatedAt = Instant.now();
    }

    public void fail(String reason) {
        status = TransactionStatus.FAILED;
        failureReason = reason;
        updatedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getRequestHash() {
        return requestHash;
    }

    public String getFromAccount() {
        return fromAccount;
    }

    public String getToAccount() {
        return toAccount;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public TransactionStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
