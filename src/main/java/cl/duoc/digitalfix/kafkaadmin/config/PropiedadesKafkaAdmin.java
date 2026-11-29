package cl.duoc.digitalfix.kafkaadmin.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * Reglas del administrador, en application.yml bajo kafkaadmin.
 *
 * @param protegidos topicos de la solucion que no se pueden borrar por la API
 * @param configuracionesPermitidas claves de configuracion de topico que se aceptan
 */
@ConfigurationProperties(prefix = "kafkaadmin")
public record PropiedadesKafkaAdmin(Long timeoutMs, List<String> protegidos, List<String> configuracionesPermitidas,
                                    Limites limites) {

    public PropiedadesKafkaAdmin {
        timeoutMs = timeoutMs == null ? 15_000L : timeoutMs;
        protegidos = protegidos == null ? List.of() : List.copyOf(protegidos);
        configuracionesPermitidas = configuracionesPermitidas == null
                ? List.of("cleanup.policy", "retention.ms", "min.insync.replicas")
                : List.copyOf(configuracionesPermitidas);
        limites = limites == null ? new Limites(null) : limites;
    }

    public Duration timeout() {
        return Duration.ofMillis(timeoutMs);
    }

    public Set<String> permitidas() {
        return Set.copyOf(configuracionesPermitidas);
    }

    public record Limites(Integer particionesMaximas) {
        public Limites {
            particionesMaximas = particionesMaximas == null ? 50 : particionesMaximas;
        }
    }
}
