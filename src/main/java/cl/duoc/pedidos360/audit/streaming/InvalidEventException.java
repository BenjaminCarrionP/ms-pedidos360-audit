package cl.duoc.pedidos360.audit.streaming;

/**
 * El evento no cumple el contrato (campos obligatorios ausentes, valores imposibles). Es un error permanente:
 * reintentarlo daría el mismo resultado, así que el manejador de errores lo envía directo al DLT.
 */
public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String message) {
        super(message);
    }
}
