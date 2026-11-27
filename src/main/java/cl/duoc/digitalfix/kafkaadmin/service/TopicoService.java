package cl.duoc.digitalfix.kafkaadmin.service;

import cl.duoc.digitalfix.kafkaadmin.config.PropiedadesKafkaAdmin;
import cl.duoc.digitalfix.kafkaadmin.error.Conflicto;
import cl.duoc.digitalfix.kafkaadmin.error.OperacionNoPermitida;
import cl.duoc.digitalfix.kafkaadmin.error.RecursoNoEncontrado;
import cl.duoc.digitalfix.kafkaadmin.web.dto.Vistas;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Operaciones sobre topicos con el AdminClient de Kafka: listar, describir
 * (particiones, lider, replicas, ISR, offsets y configuracion), crear,
 * modificar configuracion, aumentar particiones y borrar.
 *
 * Los controladores no conocen el AdminClient; todo pasa por aqui.
 */
@Service
public class TopicoService {

    private static final Logger log = LoggerFactory.getLogger(TopicoService.class);

    /** Se muestran siempre, aunque esten en su valor por defecto. */
    private static final Set<String> CLAVE = Set.of("cleanup.policy", "retention.ms", "min.insync.replicas");

    private final AdminClient admin;
    private final PropiedadesKafkaAdmin propiedades;
    private final ValidadorDeTopicos validador;
    private final ClusterService cluster;

    public TopicoService(AdminClient admin, PropiedadesKafkaAdmin propiedades, ValidadorDeTopicos validador,
                         ClusterService cluster) {
        this.admin = admin;
        this.propiedades = propiedades;
        this.validador = validador;
        this.cluster = cluster;
    }

    public List<Vistas.ResumenTopico> listar(boolean incluirInternos) {
        Set<String> nombres = Esperar.resultado(
                admin.listTopics(new ListTopicsOptions().listInternal(incluirInternos)).names(), propiedades.timeout());
        if (nombres.isEmpty()) {
            return List.of();
        }
        Map<String, TopicDescription> descripciones =
                Esperar.resultado(admin.describeTopics(nombres).allTopicNames(), propiedades.timeout());
        Map<TopicPartition, Long> mensajes = mensajesPorParticion(descripciones.values());

        return descripciones.values().stream()
                .sorted(Comparator.comparing(TopicDescription::name))
                .map(d -> new Vistas.ResumenTopico(d.name(), d.partitions().size(), replicas(d), d.isInternal(),
                        validador.esProtegido(d.name()),
                        d.partitions().stream().mapToLong(p -> mensajes.getOrDefault(
                                new TopicPartition(d.name(), p.partition()), 0L)).sum(),
                        d.partitions().stream().anyMatch(p -> p.isr().size() < p.replicas().size())))
                .toList();
    }

    public Vistas.DetalleTopico describir(String nombre) {
        TopicDescription d = descripcion(nombre);
        List<TopicPartition> particiones = d.partitions().stream()
                .map(p -> new TopicPartition(nombre, p.partition())).toList();
        Map<TopicPartition, ListOffsetsResultInfo> inicio = offsets(particiones, OffsetSpec.earliest());
        Map<TopicPartition, ListOffsetsResultInfo> fin = offsets(particiones, OffsetSpec.latest());

        List<Vistas.Particion> vistas = d.partitions().stream()
                .sorted(Comparator.comparingInt(TopicPartitionInfo::partition))
                .map(p -> {
                    TopicPartition tp = new TopicPartition(nombre, p.partition());
                    long desde = inicio.get(tp).offset();
                    long hasta = fin.get(tp).offset();
                    return new Vistas.Particion(p.partition(), p.leader() == null ? null : p.leader().id(),
                            ids(p.replicas()), ids(p.isr()), desde, hasta, Math.max(0, hasta - desde),
                            p.isr().size() < p.replicas().size());
                }).toList();

        return new Vistas.DetalleTopico(nombre, d.isInternal(), validador.esProtegido(nombre), replicas(d), vistas,
                configuraciones(nombre), gruposQueLeen(nombre));
    }

    public Vistas.DetalleTopico crear(String nombre, int particiones, short replicas, Map<String, String> configs) {
        validador.validarCreacion(nombre, particiones, replicas, configs, cluster.brokers());
        Map<String, String> limpias = configs.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().trim()));
        NewTopic topico = new NewTopic(nombre, Optional.of(particiones), Optional.of(replicas)).configs(limpias);
        try {
            Esperar.resultado(admin.createTopics(List.of(topico)).all(), propiedades.timeout());
        } catch (TopicExistsException e) {
            throw new Conflicto("El topico " + nombre + " ya existe.");
        }
        log.info("Topico {} creado: {} particiones, {} replicas, {}", nombre, particiones, replicas, limpias);
        return describir(nombre);
    }

    public Vistas.DetalleTopico cambiarConfiguracion(String nombre, Map<String, String> fijar, List<String> restablecer) {
        TopicDescription d = descripcion(nombre);
        validador.validarCambio(fijar, restablecer, replicas(d));

        List<AlterConfigOp> operaciones = new ArrayList<>();
        fijar.forEach((clave, valor) -> operaciones.add(
                new AlterConfigOp(new ConfigEntry(clave, valor.trim()), AlterConfigOp.OpType.SET)));
        restablecer.forEach(clave -> operaciones.add(
                new AlterConfigOp(new ConfigEntry(clave, null), AlterConfigOp.OpType.DELETE)));

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        Esperar.resultado(admin.incrementalAlterConfigs(Map.of(recurso, operaciones)).all(), propiedades.timeout());
        log.info("Topico {}: configuracion fijada {} y restablecida {}", nombre, fijar, restablecer);
        return describir(nombre);
    }

    /**
     * Kafka solo permite aumentar particiones. Ojo: cambia a que particion va
     * cada clave, asi que los eventos nuevos de una orden pueden caer en otra
     * particion que los antiguos.
     */
    public Vistas.DetalleTopico aumentarParticiones(String nombre, int total) {
        int actuales = descripcion(nombre).partitions().size();
        if (total <= actuales) {
            throw new IllegalArgumentException("El topico ya tiene " + actuales
                    + " particiones; Kafka solo permite aumentarlas (pide mas de " + actuales + ").");
        }
        if (total > propiedades.limites().particionesMaximas()) {
            throw new IllegalArgumentException("Como maximo " + propiedades.limites().particionesMaximas() + " particiones.");
        }
        Esperar.resultado(admin.createPartitions(Map.of(nombre, NewPartitions.increaseTo(total))).all(),
                propiedades.timeout());
        log.info("Topico {}: particiones {} -> {}", nombre, actuales, total);
        return describir(nombre);
    }

    /**
     * Para borrar hay que repetir el nombre (confirmar), como en la consola
     * de los proveedores de nube: evita borrar el topico equivocado.
     */
    public void borrar(String nombre, String confirmacion) {
        if (validador.esProtegido(nombre)) {
            throw new OperacionNoPermitida("El topico " + nombre
                    + " es parte de la solucion (o interno de Kafka) y no se borra por la API.");
        }
        if (!nombre.equals(confirmacion)) {
            throw new IllegalArgumentException("Para borrar, confirma repitiendo el nombre del topico en ?confirmar=");
        }
        descripcion(nombre);
        Esperar.resultado(admin.deleteTopics(List.of(nombre)).all(), propiedades.timeout());
        log.warn("Topico {} borrado", nombre);
    }

    private TopicDescription descripcion(String nombre) {
        try {
            return Esperar.resultado(admin.describeTopics(List.of(nombre)).allTopicNames(), propiedades.timeout())
                    .get(nombre);
        } catch (UnknownTopicOrPartitionException e) {
            throw new RecursoNoEncontrado("No existe el topico " + nombre + ".");
        }
    }

    private List<Vistas.Configuracion> configuraciones(String nombre) {
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        Config config = Esperar.resultado(admin.describeConfigs(List.of(recurso)).all(), propiedades.timeout())
                .get(recurso);
        return config.entries().stream()
                .filter(e -> !e.isSensitive())
                .filter(e -> CLAVE.contains(e.name()) || e.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG)
                .sorted(Comparator.comparing(ConfigEntry::name))
                .map(e -> new Vistas.Configuracion(e.name(), e.value(), e.source().name(), e.isDefault(), e.isReadOnly()))
                .toList();
    }

    /** Consumer groups con offsets confirmados en el topico. */
    private List<String> gruposQueLeen(String nombre) {
        Collection<ConsumerGroupListing> grupos =
                Esperar.resultado(admin.listConsumerGroups().all(), propiedades.timeout());
        List<String> lectores = new ArrayList<>();
        for (ConsumerGroupListing g : grupos) {
            Map<TopicPartition, ?> offsets = Esperar.resultado(
                    admin.listConsumerGroupOffsets(g.groupId()).partitionsToOffsetAndMetadata(), propiedades.timeout());
            if (offsets.keySet().stream().anyMatch(tp -> tp.topic().equals(nombre))) {
                lectores.add(g.groupId());
            }
        }
        lectores.sort(String::compareTo);
        return lectores;
    }

    private Map<TopicPartition, Long> mensajesPorParticion(Collection<TopicDescription> topicos) {
        List<TopicPartition> todas = topicos.stream()
                .flatMap(d -> d.partitions().stream().map(p -> new TopicPartition(d.name(), p.partition())))
                .toList();
        if (todas.isEmpty()) {
            return Map.of();
        }
        Map<TopicPartition, ListOffsetsResultInfo> inicio = offsets(todas, OffsetSpec.earliest());
        Map<TopicPartition, ListOffsetsResultInfo> fin = offsets(todas, OffsetSpec.latest());
        Map<TopicPartition, Long> mensajes = new HashMap<>();
        for (TopicPartition tp : todas) {
            mensajes.put(tp, Math.max(0, fin.get(tp).offset() - inicio.get(tp).offset()));
        }
        return mensajes;
    }

    Map<TopicPartition, ListOffsetsResultInfo> offsets(Collection<TopicPartition> particiones, OffsetSpec tipo) {
        Map<TopicPartition, OffsetSpec> pedido = new HashMap<>();
        particiones.forEach(tp -> pedido.put(tp, tipo));
        return Esperar.resultado(admin.listOffsets(pedido).all(), propiedades.timeout());
    }

    private static int replicas(TopicDescription d) {
        return d.partitions().isEmpty() ? 0 : d.partitions().get(0).replicas().size();
    }

    private static List<Integer> ids(List<Node> nodos) {
        return nodos.stream().map(Node::id).toList();
    }
}
