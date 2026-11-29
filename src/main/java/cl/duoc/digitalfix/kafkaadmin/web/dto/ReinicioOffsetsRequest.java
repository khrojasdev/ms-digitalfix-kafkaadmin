package cl.duoc.digitalfix.kafkaadmin.web.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

/**
 * POST /consumer-groups/{grupo}/offsets:
 * {"topico": "digitalfix.ordenes.actividad", "hacia": "INICIO"}
 *
 * INICIO: el grupo vuelve a leer todo lo que el topico conserva (reproceso).
 * FIN: salta lo pendiente (descarta el lag).
 */
public record ReinicioOffsetsRequest(
        @NotBlank(message = "es obligatorio") String topico,
        @NotBlank(message = "es obligatorio")
        @Pattern(regexp = "INICIO|FIN", message = "debe ser INICIO o FIN") String hacia
) {
}
