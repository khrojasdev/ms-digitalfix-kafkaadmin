package cl.duoc.digitalfix.kafkaadmin.error;

/** La operacion no se permite sobre ese recurso, por ejemplo borrar un topico protegido (403). */
public class OperacionNoPermitida extends RuntimeException {
    public OperacionNoPermitida(String mensaje) {
        super(mensaje);
    }
}
