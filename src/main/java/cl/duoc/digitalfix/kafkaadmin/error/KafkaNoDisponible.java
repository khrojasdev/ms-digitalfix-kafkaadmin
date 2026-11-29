package cl.duoc.digitalfix.kafkaadmin.error;

/** No se pudo hablar con el cluster a tiempo (502). */
public class KafkaNoDisponible extends RuntimeException {
    public KafkaNoDisponible(String mensaje, Throwable causa) {
        super(mensaje, causa);
    }
}
