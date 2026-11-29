package cl.duoc.digitalfix.kafkaadmin.web;

import cl.duoc.digitalfix.kafkaadmin.service.TopicoService;
import cl.duoc.digitalfix.kafkaadmin.web.dto.CambioConfiguracionRequest;
import cl.duoc.digitalfix.kafkaadmin.web.dto.ParticionesRequest;
import cl.duoc.digitalfix.kafkaadmin.web.dto.TopicoRequest;
import cl.duoc.digitalfix.kafkaadmin.web.dto.Vistas;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/** Topicos: listar, describir, crear, modificar configuracion, aumentar particiones y borrar. */
@RestController
@RequestMapping("/topics")
public class TopicoController {

    private final TopicoService topicos;

    public TopicoController(TopicoService topicos) {
        this.topicos = topicos;
    }

    @GetMapping
    public List<Vistas.ResumenTopico> listar(@RequestParam(defaultValue = "false") boolean internos) {
        return topicos.listar(internos);
    }

    @GetMapping("/{nombre}")
    public Vistas.DetalleTopico describir(@PathVariable String nombre) {
        return topicos.describir(nombre);
    }

    @PostMapping
    public ResponseEntity<Vistas.DetalleTopico> crear(@Valid @RequestBody TopicoRequest pedido) {
        return ResponseEntity.status(HttpStatus.CREATED).body(topicos.crear(pedido.nombre(), pedido.particiones(),
                pedido.replicas(), pedido.configuracionesONada()));
    }

    @PutMapping("/{nombre}/config")
    public Vistas.DetalleTopico cambiarConfiguracion(@PathVariable String nombre,
                                                     @RequestBody CambioConfiguracionRequest pedido) {
        return topicos.cambiarConfiguracion(nombre, pedido.fijarONada(), pedido.restablecerONada());
    }

    @PutMapping("/{nombre}/partitions")
    public Vistas.DetalleTopico aumentarParticiones(@PathVariable String nombre,
                                                    @Valid @RequestBody ParticionesRequest pedido) {
        return topicos.aumentarParticiones(nombre, pedido.total());
    }

    /** DELETE /topics/{nombre}?confirmar={nombre} */
    @DeleteMapping("/{nombre}")
    public Vistas.Operacion borrar(@PathVariable String nombre, @RequestParam(required = false) String confirmar) {
        topicos.borrar(nombre, confirmar);
        return new Vistas.Operacion("Topico " + nombre + " borrado.");
    }
}
