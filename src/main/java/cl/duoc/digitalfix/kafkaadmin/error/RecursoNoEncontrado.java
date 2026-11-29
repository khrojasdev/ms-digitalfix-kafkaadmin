package cl.duoc.digitalfix.kafkaadmin.error;

/** El topico o el consumer group no existe (404). */
public class RecursoNoEncontrado extends RuntimeException {
    public RecursoNoEncontrado(String mensaje) {
        super(mensaje);
    }
}
