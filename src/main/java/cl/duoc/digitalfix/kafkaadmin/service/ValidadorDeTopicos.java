package cl.duoc.digitalfix.kafkaadmin.service;

import cl.duoc.digitalfix.kafkaadmin.config.PropiedadesKafkaAdmin;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reglas que se revisan antes de pedirle algo a Kafka, para responder 400 con
 * un mensaje claro en vez de un error del broker.
 */
@Component
public class ValidadorDeTopicos {

    private static final Set<String> POLITICAS = Set.of("delete", "compact", "compact,delete", "delete,compact");
    private static final Set<String> COMPRESIONES = Set.of("uncompressed", "zstd", "lz4", "snappy", "gzip", "producer");
    private static final Set<String> NUMERICAS = Set.of("retention.ms", "retention.bytes", "segment.ms", "segment.bytes",
            "max.message.bytes", "delete.retention.ms", "min.compaction.lag.ms", "max.compaction.lag.ms",
            "min.insync.replicas");

    private final PropiedadesKafkaAdmin propiedades;

    public ValidadorDeTopicos(PropiedadesKafkaAdmin propiedades) {
        this.propiedades = propiedades;
    }

    public boolean esProtegido(String topico) {
        return topico.startsWith("_") || propiedades.protegidos().contains(topico);
    }

    /**
     * @param brokers cuantos brokers tiene el cluster: no se pueden pedir mas replicas
     */
    public void validarCreacion(String nombre, int particiones, short replicas, Map<String, String> configs, int brokers) {
        List<String> errores = new ArrayList<>();
        if (nombre.startsWith("_")) {
            errores.add("nombre: los topicos que empiezan con '_' son internos de Kafka");
        }
        if (particiones > propiedades.limites().particionesMaximas()) {
            errores.add("particiones: como maximo " + propiedades.limites().particionesMaximas());
        }
        if (replicas > brokers) {
            errores.add("replicas: el cluster tiene " + brokers + " broker(s); no puede haber mas replicas que brokers");
        }
        errores.addAll(erroresDeConfiguracion(configs, replicas));
        lanzarSiHay(errores);
    }

    public void validarCambio(Map<String, String> fijar, List<String> restablecer, int replicasDelTopico) {
        List<String> errores = new ArrayList<>(erroresDeConfiguracion(fijar, replicasDelTopico));
        for (String clave : restablecer) {
            if (!propiedades.permitidas().contains(clave)) {
                errores.add(clave + ": no se administra por esta API");
            }
        }
        if (fijar.isEmpty() && restablecer.isEmpty()) {
            errores.add("indica al menos una configuracion en 'fijar' o 'restablecer'");
        }
        lanzarSiHay(errores);
    }

    List<String> erroresDeConfiguracion(Map<String, String> configs, int replicas) {
        List<String> errores = new ArrayList<>();
        configs.forEach((clave, valor) -> {
            if (!propiedades.permitidas().contains(clave)) {
                errores.add(clave + ": no se administra por esta API (permitidas: "
                        + String.join(", ", propiedades.configuracionesPermitidas()) + ")");
                return;
            }
            if (valor == null || valor.isBlank()) {
                errores.add(clave + ": el valor no puede ir vacio");
                return;
            }
            String v = valor.trim();
            if (clave.equals("cleanup.policy") && !POLITICAS.contains(v)) {
                errores.add("cleanup.policy: debe ser delete, compact o compact,delete");
            }
            if (clave.equals("compression.type") && !COMPRESIONES.contains(v)) {
                errores.add("compression.type: debe ser uno de " + COMPRESIONES);
            }
            if (NUMERICAS.contains(clave)) {
                try {
                    long n = Long.parseLong(v);
                    if (n < -1) {
                        errores.add(clave + ": debe ser -1 (sin limite) o mayor");
                    }
                    if (clave.equals("min.insync.replicas") && (n < 1 || n > replicas)) {
                        errores.add("min.insync.replicas: entre 1 y las replicas del topico (" + replicas + ")");
                    }
                } catch (NumberFormatException e) {
                    errores.add(clave + ": debe ser un numero");
                }
            }
        });
        return errores;
    }

    private static void lanzarSiHay(List<String> errores) {
        if (!errores.isEmpty()) {
            throw new DatosInvalidos(errores);
        }
    }

    /** 400 con la lista de problemas. */
    public static class DatosInvalidos extends IllegalArgumentException {
        private final List<String> detalles;

        public DatosInvalidos(List<String> detalles) {
            super("parametros invalidos");
            this.detalles = List.copyOf(detalles);
        }

        public List<String> detalles() {
            return detalles;
        }
    }
}
