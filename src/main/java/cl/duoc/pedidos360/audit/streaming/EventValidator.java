package cl.duoc.pedidos360.audit.streaming;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.Set;
import java.util.stream.Collectors;

/** Valida un evento contra las anotaciones de su DTO (Bean Validation) antes de procesarlo. */
@Component
public class EventValidator {

    private final Validator validator;

    public EventValidator(Validator validator) {
        this.validator = validator;
    }

    public <T> T validate(T event, EventMetadata meta) {
        if (event == null) {
            throw new InvalidEventException("Evento vacío en " + meta);
        }
        Set<ConstraintViolation<T>> violations = validator.validate(event);
        if (!violations.isEmpty()) {
            String detail = violations.stream()
                    .sorted(Comparator.comparing(v -> v.getPropertyPath().toString()))
                    .map(v -> v.getPropertyPath() + " " + v.getMessage())
                    .collect(Collectors.joining("; "));
            throw new InvalidEventException(event.getClass().getSimpleName() + " inválido en " + meta + ": " + detail);
        }
        return event;
    }
}
