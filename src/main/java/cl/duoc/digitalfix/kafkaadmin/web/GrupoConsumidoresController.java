package cl.duoc.digitalfix.kafkaadmin.web;

import cl.duoc.digitalfix.kafkaadmin.service.GrupoConsumidoresService;
import cl.duoc.digitalfix.kafkaadmin.web.dto.ReinicioOffsetsRequest;
import cl.duoc.digitalfix.kafkaadmin.web.dto.Vistas;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Consumer groups: estado, miembros, offsets y lag. */
@RestController
@RequestMapping("/consumer-groups")
public class GrupoConsumidoresController {

    private final GrupoConsumidoresService grupos;

    public GrupoConsumidoresController(GrupoConsumidoresService grupos) {
        this.grupos = grupos;
    }

    @GetMapping
    public List<Vistas.ResumenGrupo> listar() {
        return grupos.listar();
    }

    @GetMapping("/{grupo}")
    public Vistas.DetalleGrupo describir(@PathVariable String grupo) {
        return grupos.describir(grupo);
    }

    @PostMapping("/{grupo}/offsets")
    public Vistas.DetalleGrupo moverOffsets(@PathVariable String grupo, @Valid @RequestBody ReinicioOffsetsRequest pedido) {
        return grupos.moverOffsets(grupo, pedido.topico(), pedido.hacia());
    }
}
