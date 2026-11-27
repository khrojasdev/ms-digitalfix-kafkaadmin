package cl.duoc.digitalfix.kafkaadmin.service;

import cl.duoc.digitalfix.kafkaadmin.config.PropiedadesKafkaAdmin;
import cl.duoc.digitalfix.kafkaadmin.web.dto.Vistas;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.Node;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Comparator;

/** Brokers del cluster, su rack y quien es el controlador. */
@Service
public class ClusterService {

    private final AdminClient admin;
    private final PropiedadesKafkaAdmin propiedades;

    public ClusterService(AdminClient admin, PropiedadesKafkaAdmin propiedades) {
        this.admin = admin;
        this.propiedades = propiedades;
    }

    public Vistas.Cluster describir() {
        DescribeClusterResult r = admin.describeCluster();
        Collection<Node> nodos = Esperar.resultado(r.nodes(), propiedades.timeout());
        Node controlador = Esperar.resultado(r.controller(), propiedades.timeout());
        return new Vistas.Cluster(Esperar.resultado(r.clusterId(), propiedades.timeout()),
                controlador == null || controlador.isEmpty() ? null : controlador.id(),
                nodos.stream().sorted(Comparator.comparingInt(Node::id))
                        .map(n -> new Vistas.Nodo(n.id(), n.host(), n.port(), n.rack())).toList());
    }

    public int brokers() {
        return Esperar.resultado(admin.describeCluster().nodes(), propiedades.timeout()).size();
    }
}
