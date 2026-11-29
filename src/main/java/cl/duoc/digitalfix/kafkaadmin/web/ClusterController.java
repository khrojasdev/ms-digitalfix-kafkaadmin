package cl.duoc.digitalfix.kafkaadmin.web;

import cl.duoc.digitalfix.kafkaadmin.service.ClusterService;
import cl.duoc.digitalfix.kafkaadmin.web.dto.Vistas;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** GET /cluster: brokers, racks y controlador. */
@RestController
@RequestMapping("/cluster")
public class ClusterController {

    private final ClusterService cluster;

    public ClusterController(ClusterService cluster) {
        this.cluster = cluster;
    }

    @GetMapping
    public Vistas.Cluster describir() {
        return cluster.describir();
    }
}
