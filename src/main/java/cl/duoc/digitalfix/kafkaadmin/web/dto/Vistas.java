package cl.duoc.digitalfix.kafkaadmin.web.dto;

import java.util.List;
import java.util.Map;

/** Respuestas de la API. */
public final class Vistas {

    private Vistas() {
    }

    public record Nodo(int id, String host, int puerto, String rack) {
    }

    public record Cluster(String clusterId, Integer controlador, List<Nodo> brokers) {
    }

    public record ResumenTopico(String nombre, int particiones, int replicas, boolean interno, boolean protegido,
                                long mensajes, boolean subReplicado) {
    }

    /**
     * @param mensajes fin - inicio: lo que la particion conserva hoy
     * @param subReplicada hay replicas fuera de sincronia (ISR menor que las replicas)
     */
    public record Particion(int numero, Integer lider, List<Integer> replicas, List<Integer> enSincronia,
                            long offsetInicio, long offsetFin, long mensajes, boolean subReplicada) {
    }

    public record Configuracion(String nombre, String valor, String origen, boolean porDefecto, boolean soloLectura) {
    }

    public record DetalleTopico(String nombre, boolean interno, boolean protegido, int replicas,
                                List<Particion> particiones, List<Configuracion> configuraciones,
                                List<String> gruposQueLoLeen) {
    }

    public record ResumenGrupo(String grupo, String estado, boolean simple) {
    }

    public record Miembro(String consumidor, String cliente, String host, List<String> particiones) {
    }

    /**
     * @param offsetConfirmado hasta donde el grupo confirmo; null si nunca confirmo en esa particion
     * @param lag mensajes que el grupo aun no procesa (offsetFin - offsetConfirmado)
     */
    public record OffsetDeParticion(String topico, int particion, Long offsetConfirmado, long offsetFin, Long lag,
                                    String consumidor) {
    }

    public record DetalleGrupo(String grupo, String estado, String asignador, Integer coordinador,
                               List<Miembro> miembros, List<OffsetDeParticion> offsets, long lagTotal,
                               Map<String, Long> lagPorTopico) {
    }

    public record Operacion(String mensaje) {
    }
}
