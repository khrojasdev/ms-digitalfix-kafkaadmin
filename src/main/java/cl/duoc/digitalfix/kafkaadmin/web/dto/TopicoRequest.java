package cl.duoc.digitalfix.kafkaadmin.web.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.util.Map;

/**
 * POST /topics:
 * {"nombre": "digitalfix.pruebas", "particiones": 3, "replicas": 3,
 *  "configuraciones": {"cleanup.policy": "delete", "retention.ms": "604800000"}}
 */
public record TopicoRequest(
        @NotBlank(message = "es obligatorio")
        @Pattern(regexp = "[a-zA-Z0-9._-]{1,249}",
                message = "solo letras, numeros, punto, guion y guion bajo (hasta 249)")
        String nombre,

        @NotNull(message = "es obligatorio")
        @Min(value = 1, message = "al menos 1")
        Integer particiones,

        @NotNull(message = "es obligatorio")
        @Min(value = 1, message = "al menos 1")
        @Max(value = 5, message = "como maximo 5")
        Short replicas,

        Map<String, String> configuraciones
) {
    public Map<String, String> configuracionesONada() {
        return configuraciones == null ? Map.of() : configuraciones;
    }
}
