package cl.duoc.digitalfix.kafkaadmin;

import cl.duoc.digitalfix.kafkaadmin.config.PropiedadesKafkaAdmin;
import cl.duoc.digitalfix.kafkaadmin.service.ValidadorDeTopicos;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class ValidadorDeTopicosTest {

    private final ValidadorDeTopicos validador = new ValidadorDeTopicos(new PropiedadesKafkaAdmin(null,
            List.of("digitalfix.ordenes.actividad"),
            List.of("cleanup.policy", "retention.ms", "min.insync.replicas", "compression.type"), null));

    private List<String> errores(Runnable r) {
        ValidadorDeTopicos.DatosInvalidos e = catchThrowableOfType(r::run, ValidadorDeTopicos.DatosInvalidos.class);
        return e == null ? List.of() : e.detalles();
    }

    @Test
    void aceptaUnTopicoComoLosDeLaSolucion() {
        assertThatCode(() -> validador.validarCreacion("digitalfix.pruebas", 3, (short) 3,
                Map.of("cleanup.policy", "compact,delete", "retention.ms", "604800000", "min.insync.replicas", "2"), 3))
                .doesNotThrowAnyException();
    }

    @Test
    void noPermiteMasReplicasQueBrokersNiConfiguracionesDesconocidas() {
        List<String> e = errores(() -> validador.validarCreacion("t", 3, (short) 3,
                Map.of("unclean.leader.election.enable", "true", "cleanup.policy", "borrar"), 1));
        assertThat(e).anyMatch(m -> m.startsWith("replicas:"))
                .anyMatch(m -> m.startsWith("unclean.leader.election.enable:"))
                .anyMatch(m -> m.startsWith("cleanup.policy:"));
    }

    @Test
    void minInsyncNoPuedeSuperarLasReplicasYLosNumerosSeRevisan() {
        assertThat(errores(() -> validador.validarCreacion("t", 1, (short) 2, Map.of("min.insync.replicas", "3"), 3)))
                .anyMatch(m -> m.startsWith("min.insync.replicas:"));
        assertThat(errores(() -> validador.validarCreacion("t", 1, (short) 1, Map.of("retention.ms", "siete dias"), 3)))
                .anyMatch(m -> m.contains("debe ser un numero"));
        assertThat(errores(() -> validador.validarCreacion("_interno", 1, (short) 1, Map.of(), 3)))
                .anyMatch(m -> m.contains("internos"));
    }

    @Test
    void unCambioSinNadaQueCambiarEsInvalido() {
        assertThat(errores(() -> validador.validarCambio(Map.of(), List.of(), 3))).isNotEmpty();
        assertThat(errores(() -> validador.validarCambio(Map.of(), List.of("segment.bytes"), 3)))
                .anyMatch(m -> m.startsWith("segment.bytes:"));
    }

    @Test
    void losTopicosDeLaSolucionYLosInternosEstanProtegidos() {
        assertThat(validador.esProtegido("digitalfix.ordenes.actividad")).isTrue();
        assertThat(validador.esProtegido("__consumer_offsets")).isTrue();
        assertThat(validador.esProtegido("digitalfix.pruebas")).isFalse();
    }
}
