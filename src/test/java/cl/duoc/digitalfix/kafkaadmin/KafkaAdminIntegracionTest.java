package cl.duoc.digitalfix.kafkaadmin;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * La API contra un broker de Kafka embebido (un solo broker, por eso las
 * pruebas usan 1 replica): ciclo de vida de un topico y lag de un consumer
 * group.
 */
@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 3, topics = "digitalfix.ordenes.actividad",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@DirtiesContext
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaAdminIntegracionTest {

    private static final String TOPICO = "digitalfix.pruebas";

    @Autowired private MockMvc mvc;
    @Autowired private EmbeddedKafkaBroker broker;

    @Test
    @Order(1)
    void creaUnTopicoConSusParametros() throws Exception {
        mvc.perform(post("/topics").contentType(MediaType.APPLICATION_JSON).content("""
                        {"nombre": "%s", "particiones": 3, "replicas": 1,
                         "configuraciones": {"cleanup.policy": "compact,delete", "retention.ms": "86400000"}}
                        """.formatted(TOPICO)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.particiones.length()").value(3))
                .andExpect(jsonPath("$.configuraciones[?(@.nombre == 'cleanup.policy')].valor").value("compact,delete"))
                .andExpect(jsonPath("$.configuraciones[?(@.nombre == 'retention.ms')].valor").value("86400000"));

        mvc.perform(post("/topics").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"nombre\": \"" + TOPICO + "\", \"particiones\": 1, \"replicas\": 1}"))
                .andExpect(status().isConflict());
        // Un solo broker: 3 replicas es imposible.
        mvc.perform(post("/topics").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"nombre\": \"otro\", \"particiones\": 1, \"replicas\": 3}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detalles[0]").value(org.hamcrest.Matchers.startsWith("replicas:")));
    }

    @Test
    @Order(2)
    void modificaLaConfiguracionYAumentaParticiones() throws Exception {
        mvc.perform(put("/topics/" + TOPICO + "/config").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"fijar\": {\"retention.ms\": \"3600000\"}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.configuraciones[?(@.nombre == 'retention.ms')].valor").value("3600000"));

        mvc.perform(put("/topics/" + TOPICO + "/partitions").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"total\": 2}"))
                .andExpect(status().isBadRequest());
        mvc.perform(put("/topics/" + TOPICO + "/partitions").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"total\": 4}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.particiones.length()").value(4));
    }

    @Test
    @Order(3)
    void muestraElLagDeUnConsumerGroup() throws Exception {
        Map<String, Object> productor = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        try (KafkaProducer<String, String> p = new KafkaProducer<>(productor, new StringSerializer(), new StringSerializer())) {
            for (int i = 0; i < 5; i++) {
                p.send(new ProducerRecord<>("digitalfix.ordenes.actividad", "orden-" + i, "{}")).get();
            }
        }
        // El grupo lee 0 mensajes y confirma el inicio: queda con lag 5.
        Map<String, Object> consumidor = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.GROUP_ID_CONFIG, "report-tiempo-real",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (Consumer<String, String> c = new KafkaConsumer<>(consumidor, new StringDeserializer(), new StringDeserializer())) {
            c.subscribe(List.of("digitalfix.ordenes.actividad"));
            long limite = System.currentTimeMillis() + 20_000;
            while (c.assignment().isEmpty() && System.currentTimeMillis() < limite) {
                c.poll(Duration.ofMillis(200));
            }
            c.seekToBeginning(c.assignment());
            c.assignment().forEach(c::position);
            c.commitSync();
        }

        mvc.perform(get("/consumer-groups"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.grupo == 'report-tiempo-real')]").exists());
        mvc.perform(get("/consumer-groups/report-tiempo-real"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.lagTotal").value(5))
                .andExpect(jsonPath("$.lagPorTopico['digitalfix.ordenes.actividad']").value(5));

        // Sin consumidores activos se puede saltar lo pendiente.
        mvc.perform(post("/consumer-groups/report-tiempo-real/offsets").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"topico\": \"digitalfix.ordenes.actividad\", \"hacia\": \"FIN\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.lagTotal").value(0));

        mvc.perform(get("/topics/digitalfix.ordenes.actividad"))
                .andExpect(jsonPath("$.protegido").value(true))
                .andExpect(jsonPath("$.gruposQueLoLeen[0]").value("report-tiempo-real"));
        mvc.perform(get("/consumer-groups/no-existe")).andExpect(status().isNotFound());
    }

    @Test
    @Order(4)
    void borrarPideConfirmacionYRespetaLosProtegidos() throws Exception {
        mvc.perform(delete("/topics/digitalfix.ordenes.actividad").param("confirmar", "digitalfix.ordenes.actividad"))
                .andExpect(status().isForbidden());
        mvc.perform(delete("/topics/" + TOPICO)).andExpect(status().isBadRequest());
        mvc.perform(delete("/topics/" + TOPICO).param("confirmar", TOPICO)).andExpect(status().isOk());
        mvc.perform(get("/topics/no-existe")).andExpect(status().isNotFound());
    }

    @Test
    @Order(5)
    void describeElCluster() throws Exception {
        mvc.perform(get("/cluster"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.brokers.length()").value(1));
    }
}
