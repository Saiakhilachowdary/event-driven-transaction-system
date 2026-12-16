package io.github.saiakhilachowdary.txn.common;

/**
 * A failure that will not succeed on retry (bad data, unknown account).
 * The consumer sends these straight to the dead-letter topic instead of
 * retrying them.
 */
public class NonRetryableException extends RuntimeException {
    public NonRetryableException(String message) {
        super(message);
    }

    public NonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}
