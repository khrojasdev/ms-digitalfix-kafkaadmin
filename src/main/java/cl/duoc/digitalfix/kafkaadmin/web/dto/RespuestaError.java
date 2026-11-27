package cl.duoc.digitalfix.kafkaadmin.web.dto;

import java.util.List;

/** Mismo formato de error que ms-digitalfix-rabbitadmin. */
public record RespuestaError(int status, String mensaje, List<String> detalles) {
}
