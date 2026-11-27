package cl.duoc.digitalfix.kafkaadmin.error;

/** El estado actual impide la operacion: el topico ya existe, el grupo tiene consumidores activos (409). */
public class Conflicto extends RuntimeException {
    public Conflicto(String mensaje) {
        super(mensaje);
    }
}
