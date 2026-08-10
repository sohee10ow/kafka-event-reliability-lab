package demo.kafka.exception;

public class KafkaDemoValidationException extends RuntimeException {

    public KafkaDemoValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}
