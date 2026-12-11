package io.github.hoangduoc0603.commercehub.order.application.exception;

/**
 * @author duochv on 12/10/26 10:54
 */
public class InvalidQualityException extends RuntimeException {
    public InvalidQualityException(String message) {
        super(message);
    }

    public InvalidQualityException(String message, Throwable cause) {
        super(message, cause);
    }
}
