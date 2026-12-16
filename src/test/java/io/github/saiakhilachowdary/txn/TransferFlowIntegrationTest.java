package io.github.saiakhilachowdary.txn;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.saiakhilachowdary.txn.account.Account;
import io.github.saiakhilachowdary.txn.account.AccountRepository;
import io.github.saiakhilachowdary.txn.api.TransferController;
import io.github.saiakhilachowdary.txn.api.TransferController.TransactionResponse;
import io.github.saiakhilachowdary.txn.messaging.LedgerConsumer;
import io.github.saiakhilachowdary.txn.messaging.LedgerService;
import io.github.saiakhilachowdary.txn.messaging.TransactionCreatedEvent;
import io.github.saiakhilachowdary.txn.outbox.OutboxRepository;
import io.github.saiakhilachowdary.txn.transaction.TransactionRepository;
import io.github.saiakhilachowdary.txn.transaction.TransactionStatus;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class TransferFlowIntegrationTest extends IntegrationTestBase {

    @Autowired TestRestTemplate http;
    @Autowired AccountRepository accounts;
    @Autowired TransactionRepository transactions;
    @Autowired OutboxRepository outbox;
    @Autowired LedgerService ledger;
    @Autowired LedgerConsumer consumer;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ObjectMapper mapper;
    @Value("${app.kafka.transactions-topic}") String topic;

    @Test
    void transferIsAppliedAsynchronously() {
        String from = newAccount("100.00");
        String to = newAccount("0.00");

        ResponseEntity<TransactionResponse> res = transfer(UUID.randomUUID().toString(), from, to, "40.00");

        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(res.getBody().status()).isEqualTo("PENDING");

        awaitStatus(res.getBody().id(), TransactionStatus.COMPLETED);
        assertBalance(from, "60.00");
        assertBalance(to, "40.00");
    }

    @Test
    void retryWithSameIdempotencyKeyDoesNotChargeTwice() {
        String from = newAccount("100.00");
        String to = newAccount("0.00");
        String key = UUID.randomUUID().toString();

        ResponseEntity<TransactionResponse> first = transfer(key, from, to, "25.00");
        ResponseEntity<TransactionResponse> second = transfer(key, from, to, "25.00");

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getHeaders().getFirst(TransferController.REPLAYED_HEADER)).isEqualTo("true");
        assertThat(second.getBody().id()).isEqualTo(first.getBody().id());

        awaitStatus(first.getBody().id(), TransactionStatus.COMPLETED);
        assertBalance(from, "75.00");
        assertBalance(to, "25.00");
    }

    @Test
    void reusingKeyWithDifferentBodyIsRejected() {
        String from = newAccount("100.00");
        String to = newAccount("0.00");
        String key = UUID.randomUUID().toString();

        transfer(key, from, to, "10.00");
        ResponseEntity<String> res = rawTransfer(key, from, to, "99.00");

        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
    }

    @Test
    void insufficientFundsFailsWithoutMovingMoney() {
        String from = newAccount("10.00");
        String to = newAccount("0.00");

        ResponseEntity<TransactionResponse> res = transfer(UUID.randomUUID().toString(), from, to, "50.00");

        TransactionResponse done = awaitStatus(res.getBody().id(), TransactionStatus.FAILED);
        assertThat(done.failureReason()).isEqualTo(LedgerService.INSUFFICIENT_FUNDS);
        assertBalance(from, "10.00");
        assertBalance(to, "0.00");
    }

    @Test
    void duplicateEventDeliveryIsAppliedOnce() throws Exception {
        String from = newAccount("100.00");
        String to = newAccount("0.00");
        ResponseEntity<TransactionResponse> res = transfer(UUID.randomUUID().toString(), from, to, "30.00");
        UUID id = res.getBody().id();
        awaitStatus(id, TransactionStatus.COMPLETED);

        // Kafka is at-least-once: simulate the same event arriving again.
        String payload = outbox.findFirstByAggregateId(id).orElseThrow().getPayload();
        TransactionCreatedEvent event = mapper.readValue(payload, TransactionCreatedEvent.class);
        ledger.apply(event);
        kafka.send(topic, from, payload).get();

        Thread.sleep(1500);
        assertBalance(from, "70.00");
        assertBalance(to, "30.00");
    }

    @Test
    void concurrentTransfersNeverOverdrawAnAccount() throws Exception {
        String from = newAccount("100.00");
        String to = newAccount("0.00");

        ExecutorService pool = Executors.newFixedThreadPool(10);
        List<Future<ResponseEntity<TransactionResponse>>> calls = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            calls.add(pool.submit(() -> transfer(UUID.randomUUID().toString(), from, to, "10.00")));
        }
        List<UUID> ids = new ArrayList<>();
        for (Future<ResponseEntity<TransactionResponse>> call : calls) {
            ids.add(call.get().getBody().id());
        }
        pool.shutdown();

        await().atMost(Duration.ofSeconds(30)).until(() ->
                ids.stream().allMatch(id -> !transactions.findById(id).orElseThrow().isPending()));

        long completed = ids.stream()
                .filter(id -> transactions.findById(id).orElseThrow().getStatus() == TransactionStatus.COMPLETED)
                .count();
        assertThat(completed).isEqualTo(10);
        assertBalance(from, "0.00");
        assertBalance(to, "100.00");
    }

    @Test
    void malformedMessageGoesToDeadLetterTopic() throws Exception {
        long before = consumer.deadLetteredCount();

        kafka.send(topic, "bad-key", "{ this is not valid json").get();

        await().atMost(Duration.ofSeconds(30)).until(() -> consumer.deadLetteredCount() > before);
    }

    @Test
    void unknownAccountReturns404() {
        String to = newAccount("0.00");
        ResponseEntity<String> res = rawTransfer(UUID.randomUUID().toString(), "NO-SUCH-ACCT", to, "5.00");
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void missingIdempotencyKeyReturns400() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> res = http.exchange("/api/v1/transfers", HttpMethod.POST,
                new HttpEntity<>(Map.of("fromAccount", "A", "toAccount", "B", "amount", "1.00"), headers),
                String.class);
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void outboxIsFullyDrained() {
        String from = newAccount("50.00");
        String to = newAccount("0.00");
        transfer(UUID.randomUUID().toString(), from, to, "5.00");

        await().atMost(Duration.ofSeconds(15)).until(() -> outbox.countByPublishedAtIsNull() == 0);
    }

    // --- helpers ---------------------------------------------------------

    private String newAccount(String balance) {
        String id = "T-" + UUID.randomUUID().toString().substring(0, 8);
        accounts.save(new Account(id, "Test " + id, new BigDecimal(balance), "USD"));
        return id;
    }

    private ResponseEntity<TransactionResponse> transfer(String key, String from, String to, String amount) {
        return http.exchange("/api/v1/transfers", HttpMethod.POST, request(key, from, to, amount),
                TransactionResponse.class);
    }

    private ResponseEntity<String> rawTransfer(String key, String from, String to, String amount) {
        return http.exchange("/api/v1/transfers", HttpMethod.POST, request(key, from, to, amount), String.class);
    }

    private HttpEntity<Map<String, Object>> request(String key, String from, String to, String amount) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(TransferController.IDEMPOTENCY_KEY, key);
        return new HttpEntity<>(Map.of("fromAccount", from, "toAccount", to, "amount", new BigDecimal(amount)),
                headers);
    }

    private TransactionResponse awaitStatus(UUID id, TransactionStatus expected) {
        await().atMost(Duration.ofSeconds(20)).until(() ->
                http.getForObject("/api/v1/transfers/" + id, TransactionResponse.class)
                        .status().equals(expected.name()));
        return http.getForObject("/api/v1/transfers/" + id, TransactionResponse.class);
    }

    private void assertBalance(String accountId, String expected) {
        BigDecimal actual = accounts.findById(accountId).orElseThrow().getBalance();
        assertThat(actual).isEqualByComparingTo(expected);
    }
}
