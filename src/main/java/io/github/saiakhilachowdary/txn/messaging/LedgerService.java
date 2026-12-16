package io.github.saiakhilachowdary.txn.messaging;

import io.github.saiakhilachowdary.txn.account.Account;
import io.github.saiakhilachowdary.txn.account.AccountRepository;
import io.github.saiakhilachowdary.txn.common.NonRetryableException;
import io.github.saiakhilachowdary.txn.transaction.Transaction;
import io.github.saiakhilachowdary.txn.transaction.TransactionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Applies a transfer to account balances exactly once, even though Kafka
 * delivers at least once.
 */
@Service
public class LedgerService {

    public static final String INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS";

    private static final Logger log = LoggerFactory.getLogger(LedgerService.class);

    private final TransactionRepository transactions;
    private final AccountRepository accounts;
    private final ProcessedEventRepository processedEvents;

    public LedgerService(TransactionRepository transactions,
                         AccountRepository accounts,
                         ProcessedEventRepository processedEvents) {
        this.transactions = transactions;
        this.accounts = accounts;
        this.processedEvents = processedEvents;
    }

    @Transactional
    public void apply(TransactionCreatedEvent event) {
        // 1. Lock the transaction row first. A duplicate delivery of the same
        //    event waits here, then sees the transaction is no longer PENDING.
        Transaction txn = transactions.findByIdForUpdate(event.transactionId())
                .orElseThrow(() -> new NonRetryableException("unknown transaction " + event.transactionId()));

        if (processedEvents.existsById(event.eventId()) || !txn.isPending()) {
            log.info("Skipping duplicate event {} for transaction {}", event.eventId(), txn.getId());
            return;
        }

        // 2. Lock both accounts in a fixed (alphabetical) order. Two opposite
        //    transfers A->B and B->A then can't deadlock each other.
        String first = min(txn.getFromAccount(), txn.getToAccount());
        String second = first.equals(txn.getFromAccount()) ? txn.getToAccount() : txn.getFromAccount();
        Account a1 = lockAccount(first);
        Account a2 = lockAccount(second);
        Account from = a1.getId().equals(txn.getFromAccount()) ? a1 : a2;
        Account to = from == a1 ? a2 : a1;

        // 3. Business rule. A business rejection is a normal outcome, not an
        //    error: record it and don't retry.
        if (!from.canDebit(txn.getAmount())) {
            txn.fail(INSUFFICIENT_FUNDS);
        } else {
            from.debit(txn.getAmount());
            to.credit(txn.getAmount());
            txn.complete();
        }

        // 4. Same DB transaction as the balance change: both commit or neither.
        processedEvents.markProcessed(event.eventId());
        log.info("Transaction {} -> {}", txn.getId(), txn.getStatus());
    }

    /** Called for events that ended up on the dead-letter topic. */
    @Transactional
    public void markDeadLettered(UUID transactionId, String reason) {
        transactions.findByIdForUpdate(transactionId).ifPresent(txn -> {
            if (txn.isPending()) {
                txn.fail(truncate("DEAD_LETTERED: " + reason, 255));
            }
        });
    }

    private Account lockAccount(String id) {
        return accounts.findByIdForUpdate(id)
                .orElseThrow(() -> new NonRetryableException("unknown account " + id));
    }

    private static String min(String a, String b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    private static String truncate(String s, int max) {
        return s.length() <= max ? s : s.substring(0, max);
    }
}
