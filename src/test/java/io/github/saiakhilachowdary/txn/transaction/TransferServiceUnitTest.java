package io.github.saiakhilachowdary.txn.transaction;

import io.github.saiakhilachowdary.txn.account.Account;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TransferServiceUnitTest {

    @Test
    void requestHashIgnoresTrailingZeros() {
        String a = TransferService.requestHash(new TransferRequest("A", "B", new BigDecimal("10")));
        String b = TransferService.requestHash(new TransferRequest("A", "B", new BigDecimal("10.00")));
        assertThat(a).isEqualTo(b);
    }

    @Test
    void requestHashChangesWithAmount() {
        String a = TransferService.requestHash(new TransferRequest("A", "B", new BigDecimal("10.00")));
        String b = TransferService.requestHash(new TransferRequest("A", "B", new BigDecimal("10.01")));
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void accountCannotGoNegative() {
        Account acct = new Account("A", "Demo", new BigDecimal("5.00"), "USD");
        assertThat(acct.canDebit(new BigDecimal("5.00"))).isTrue();
        assertThatThrownBy(() -> acct.debit(new BigDecimal("5.01"))).isInstanceOf(IllegalStateException.class);
    }
}
