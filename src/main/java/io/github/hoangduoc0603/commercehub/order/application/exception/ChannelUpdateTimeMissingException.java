package io.github.hoangduoc0603.commercehub.order.application.exception;

/**
 * @author duochv on 12/10/26 10:50
 */
public class ChannelUpdateTimeMissingException extends RuntimeException {
    public ChannelUpdateTimeMissingException(String message) {
        super(message);
    }

    public ChannelUpdateTimeMissingException(String message, Throwable cause) {
        super(message, cause);
    }
}
