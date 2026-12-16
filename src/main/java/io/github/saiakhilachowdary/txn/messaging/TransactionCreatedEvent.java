package io.github.saiakhilachowdary.txn.messaging;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Published when a transfer is accepted; consumed by the ledger to move money. */
public record TransactionCreatedEvent(
        UUID eventId,
        UUID transactionId,
        String fromAccount,
        String toAccount,
        BigDecimal amount,
        Instant occurredAt
) {
    public static final String TYPE = "TransactionCreated";
}
