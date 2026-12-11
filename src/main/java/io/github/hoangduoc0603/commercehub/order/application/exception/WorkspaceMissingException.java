package io.github.hoangduoc0603.commercehub.order.application.exception;

/**
 * @author duochv on 12/10/26 10:49
 */
public class WorkspaceMissingException extends RuntimeException {
    public WorkspaceMissingException(String message) {
        super(message);
    }

    public WorkspaceMissingException(String message, Throwable cause) {
        super(message, cause);
    }
}
