package io.github.saiakhilachowdary.txn.api;

import io.github.saiakhilachowdary.txn.account.Account;
import io.github.saiakhilachowdary.txn.account.AccountRepository;
import io.github.saiakhilachowdary.txn.common.NotFoundException;
import io.github.saiakhilachowdary.txn.transaction.Transaction;
import io.github.saiakhilachowdary.txn.transaction.TransferRequest;
import io.github.saiakhilachowdary.txn.transaction.TransferService;
import io.github.saiakhilachowdary.txn.transaction.TransferService.SubmitResult;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1")
public class TransferController {

    public static final String IDEMPOTENCY_KEY = "Idempotency-Key";
    public static final String REPLAYED_HEADER = "Idempotent-Replayed";

    private final TransferService transfers;
    private final AccountRepository accounts;

    public TransferController(TransferService transfers, AccountRepository accounts) {
        this.transfers = transfers;
        this.accounts = accounts;
    }

    public record TransactionResponse(UUID id, String fromAccount, String toAccount, BigDecimal amount,
                                      String status, String failureReason, Instant createdAt,
                                      Instant updatedAt) {
        static TransactionResponse from(Transaction t) {
            return new TransactionResponse(t.getId(), t.getFromAccount(), t.getToAccount(), t.getAmount(),
                    t.getStatus().name(), t.getFailureReason(), t.getCreatedAt(), t.getUpdatedAt());
        }
    }

    public record AccountResponse(String id, String ownerName, BigDecimal balance, String currency) {
        static AccountResponse from(Account a) {
            return new AccountResponse(a.getId(), a.getOwnerName(), a.getBalance(), a.getCurrency());
        }
    }

    /**
     * 202 Accepted: the transfer is recorded and will be applied
     * asynchronously. Poll GET /transfers/{id} for the outcome.
     * A retry with the same Idempotency-Key returns the original transfer
     * with 200 and Idempotent-Replayed: true.
     */
    @PostMapping("/transfers")
    public ResponseEntity<TransactionResponse> create(
            @RequestHeader(IDEMPOTENCY_KEY) String idempotencyKey,
            @Valid @RequestBody TransferRequest request) {
        if (idempotencyKey.isBlank() || idempotencyKey.length() > 100) {
            throw new IllegalArgumentException("Idempotency-Key must be 1-100 characters");
        }
        SubmitResult result = transfers.submit(idempotencyKey, request);
        HttpStatus status = result.replayed() ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status)
                .header(REPLAYED_HEADER, String.valueOf(result.replayed()))
                .body(TransactionResponse.from(result.transaction()));
    }

    @GetMapping("/transfers/{id}")
    public TransactionResponse get(@PathVariable UUID id) {
        return TransactionResponse.from(transfers.get(id));
    }

    @GetMapping("/accounts/{id}")
    public AccountResponse account(@PathVariable String id) {
        return accounts.findById(id).map(AccountResponse::from)
                .orElseThrow(() -> new NotFoundException("account " + id + " not found"));
    }
}
