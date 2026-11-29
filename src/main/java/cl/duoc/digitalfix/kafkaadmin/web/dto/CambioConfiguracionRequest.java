package cl.duoc.digitalfix.kafkaadmin.web.dto;

import java.util.List;
import java.util.Map;

/**
 * PUT /topics/{nombre}/config:
 * {"fijar": {"retention.ms": "259200000"}, "restablecer": ["segment.ms"]}
 *
 * fijar cambia el valor; restablecer vuelve al valor por defecto del broker.
 */
public record CambioConfiguracionRequest(Map<String, String> fijar, List<String> restablecer) {
    public Map<String, String> fijarONada() {
        return fijar == null ? Map.of() : fijar;
    }

    public List<String> restablecerONada() {
        return restablecer == null ? List.of() : restablecer;
    }
}
