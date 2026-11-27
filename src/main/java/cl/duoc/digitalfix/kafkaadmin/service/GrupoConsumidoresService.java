package cl.duoc.digitalfix.kafkaadmin.service;

import cl.duoc.digitalfix.kafkaadmin.config.PropiedadesKafkaAdmin;
import cl.duoc.digitalfix.kafkaadmin.error.Conflicto;
import cl.duoc.digitalfix.kafkaadmin.error.RecursoNoEncontrado;
import cl.duoc.digitalfix.kafkaadmin.web.dto.Vistas;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Consumer groups: estado, miembros con sus particiones, offsets confirmados y
 * lag por particion (cuantos mensajes le faltan por procesar). Tambien permite
 * mover los offsets de un grupo detenido para reprocesar o saltar lo pendiente.
 */
@Service
public class GrupoConsumidoresService {

    private static final Logger log = LoggerFactory.getLogger(GrupoConsumidoresService.class);

    private final AdminClient admin;
    private final PropiedadesKafkaAdmin propiedades;
    private final TopicoService topicos;

    public GrupoConsumidoresService(AdminClient admin, PropiedadesKafkaAdmin propiedades, TopicoService topicos) {
        this.admin = admin;
        this.propiedades = propiedades;
        this.topicos = topicos;
    }

    public List<Vistas.ResumenGrupo> listar() {
        return Esperar.resultado(admin.listConsumerGroups().all(), propiedades.timeout()).stream()
                .sorted(Comparator.comparing(ConsumerGroupListing::groupId))
                .map(g -> new Vistas.ResumenGrupo(g.groupId(),
                        g.state().map(ConsumerGroupState::name).orElse("DESCONOCIDO"), g.isSimpleConsumerGroup()))
                .toList();
    }

    public Vistas.DetalleGrupo describir(String grupo) {
        ConsumerGroupDescription d = descripcion(grupo);

        Map<TopicPartition, String> duenoDe = new HashMap<>();
        List<Vistas.Miembro> miembros = new ArrayList<>();
        for (MemberDescription m : d.members()) {
            List<String> asignadas = new ArrayList<>();
            for (TopicPartition tp : m.assignment().topicPartitions()) {
                duenoDe.put(tp, m.consumerId());
                asignadas.add(tp.topic() + "-" + tp.partition());
            }
            asignadas.sort(String::compareTo);
            miembros.add(new Vistas.Miembro(m.consumerId(), m.clientId(), m.host(), asignadas));
        }

        Map<TopicPartition, OffsetAndMetadata> confirmados = Esperar.resultado(
                admin.listConsumerGroupOffsets(grupo).partitionsToOffsetAndMetadata(), propiedades.timeout());

        // Particiones con offset confirmado y las asignadas que todavia no confirman nada.
        Set<TopicPartition> todas = new HashSet<>(confirmados.keySet());
        todas.addAll(duenoDe.keySet());
        Map<TopicPartition, ListOffsetsResultInfo> fin = todas.isEmpty() ? Map.of()
                : topicos.offsets(todas, OffsetSpec.latest());

        List<Vistas.OffsetDeParticion> offsets = new ArrayList<>();
        Map<String, Long> lagPorTopico = new TreeMap<>();
        long lagTotal = 0;
        for (TopicPartition tp : todas) {
            OffsetAndMetadata confirmado = confirmados.get(tp);
            long offsetFin = fin.get(tp).offset();
            Long lag = confirmado == null ? null : Math.max(0, offsetFin - confirmado.offset());
            if (lag != null) {
                lagTotal += lag;
                lagPorTopico.merge(tp.topic(), lag, Long::sum);
            }
            offsets.add(new Vistas.OffsetDeParticion(tp.topic(), tp.partition(),
                    confirmado == null ? null : confirmado.offset(), offsetFin, lag, duenoDe.get(tp)));
        }
        offsets.sort(Comparator.comparing(Vistas.OffsetDeParticion::topico)
                .thenComparingInt(Vistas.OffsetDeParticion::particion));

        return new Vistas.DetalleGrupo(grupo, d.state().name(), d.partitionAssignor(),
                d.coordinator() == null ? null : d.coordinator().id(), miembros, offsets, lagTotal, lagPorTopico);
    }

    /**
     * Mueve los offsets del grupo en un topico al inicio (reprocesar todo lo
     * que se conserva) o al fin (saltar lo pendiente). Kafka exige que el grupo
     * no tenga consumidores activos: si los tiene, responde 409.
     */
    public Vistas.DetalleGrupo moverOffsets(String grupo, String topico, String hacia) {
        ConsumerGroupDescription d = descripcion(grupo);
        if (d.state() != ConsumerGroupState.EMPTY && d.state() != ConsumerGroupState.DEAD) {
            throw new Conflicto("El grupo " + grupo + " tiene " + d.members().size() + " consumidor(es) activo(s) (estado "
                    + d.state() + "). Detenlos antes de mover sus offsets.");
        }
        TopicDescription t;
        try {
            t = Esperar.resultado(admin.describeTopics(List.of(topico)).allTopicNames(), propiedades.timeout()).get(topico);
        } catch (UnknownTopicOrPartitionException e) {
            throw new RecursoNoEncontrado("No existe el topico " + topico + ".");
        }
        List<TopicPartition> particiones = t.partitions().stream().map(p -> new TopicPartition(topico, p.partition())).toList();
        Map<TopicPartition, ListOffsetsResultInfo> destino =
                topicos.offsets(particiones, "INICIO".equals(hacia) ? OffsetSpec.earliest() : OffsetSpec.latest());

        Map<TopicPartition, OffsetAndMetadata> nuevos = new HashMap<>();
        destino.forEach((tp, info) -> nuevos.put(tp, new OffsetAndMetadata(info.offset())));
        Esperar.resultado(admin.alterConsumerGroupOffsets(grupo, nuevos).all(), propiedades.timeout());
        log.warn("Grupo {}: offsets de {} movidos al {} ({})", grupo, topico, hacia.toLowerCase(), nuevos);
        return describir(grupo);
    }

    private ConsumerGroupDescription descripcion(String grupo) {
        ConsumerGroupDescription d;
        try {
            d = Esperar.resultado(admin.describeConsumerGroups(List.of(grupo)).all(), propiedades.timeout()).get(grupo);
        } catch (GroupIdNotFoundException e) {
            throw new RecursoNoEncontrado("No existe el consumer group " + grupo + ".");
        }
        // Kafka describe un grupo que no existe como DEAD sin miembros.
        if (d == null || (d.state() == ConsumerGroupState.DEAD && d.members().isEmpty() && !tieneOffsets(grupo))) {
            throw new RecursoNoEncontrado("No existe el consumer group " + grupo + ".");
        }
        return d;
    }

    private boolean tieneOffsets(String grupo) {
        return !Esperar.resultado(admin.listConsumerGroupOffsets(grupo).partitionsToOffsetAndMetadata(),
                propiedades.timeout()).isEmpty();
    }
}
