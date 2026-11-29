package cl.duoc.digitalfix.kafkaadmin.web;

import cl.duoc.digitalfix.kafkaadmin.error.Conflicto;
import cl.duoc.digitalfix.kafkaadmin.error.KafkaNoDisponible;
import cl.duoc.digitalfix.kafkaadmin.error.OperacionNoPermitida;
import cl.duoc.digitalfix.kafkaadmin.error.RecursoNoEncontrado;
import cl.duoc.digitalfix.kafkaadmin.service.ValidadorDeTopicos;
import cl.duoc.digitalfix.kafkaadmin.web.dto.RespuestaError;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.List;

/**
 * Codigos HTTP claros para cada caso:
 *  - datos invalidos (propios o rechazados por Kafka) -> 400
 *  - topico protegido -> 403
 *  - no existe -> 404
 *  - ya existe / grupo con consumidores activos -> 409
 *  - Kafka no responde -> 502
 */
@RestControllerAdvice
public class ManejadorErrores {

    private static final Logger log = LoggerFactory.getLogger(ManejadorErrores.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<RespuestaError> validacion(MethodArgumentNotValidException ex) {
        List<String> detalles = ex.getBindingResult().getFieldErrors().stream()
                .map(e -> e.getField() + ": " + e.getDefaultMessage())
                .toList();
        return ResponseEntity.badRequest().body(new RespuestaError(400, "parametros invalidos", detalles));
    }

    @ExceptionHandler(ValidadorDeTopicos.DatosInvalidos.class)
    public ResponseEntity<RespuestaError> datos(ValidadorDeTopicos.DatosInvalidos ex) {
        return ResponseEntity.badRequest().body(new RespuestaError(400, ex.getMessage(), ex.detalles()));
    }

    @ExceptionHandler({IllegalArgumentException.class, HttpMessageNotReadableException.class})
    public ResponseEntity<RespuestaError> argumento(Exception ex) {
        String mensaje = ex instanceof HttpMessageNotReadableException ? "el cuerpo no es un JSON valido" : ex.getMessage();
        return ResponseEntity.badRequest().body(new RespuestaError(400, mensaje, List.of()));
    }

    /** Lo que Kafka rechaza por los valores pedidos. */
    @ExceptionHandler({InvalidConfigurationException.class, InvalidPartitionsException.class,
            InvalidReplicationFactorException.class, InvalidTopicException.class, PolicyViolationException.class})
    public ResponseEntity<RespuestaError> rechazadoPorKafka(KafkaException ex) {
        return ResponseEntity.badRequest().body(new RespuestaError(400, "Kafka rechazo el cambio: " + ex.getMessage(), List.of()));
    }

    @ExceptionHandler(OperacionNoPermitida.class)
    public ResponseEntity<RespuestaError> prohibido(OperacionNoPermitida ex) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body(new RespuestaError(403, ex.getMessage(), List.of()));
    }

    @ExceptionHandler(RecursoNoEncontrado.class)
    public ResponseEntity<RespuestaError> noEncontrado(RecursoNoEncontrado ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(new RespuestaError(404, ex.getMessage(), List.of()));
    }

    @ExceptionHandler(Conflicto.class)
    public ResponseEntity<RespuestaError> conflicto(Conflicto ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(new RespuestaError(409, ex.getMessage(), List.of()));
    }

    /** El grupo volvio a tener consumidores entre la revision y el cambio. */
    @ExceptionHandler({GroupNotEmptyException.class, UnknownMemberIdException.class})
    public ResponseEntity<RespuestaError> grupoActivo(KafkaException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(new RespuestaError(409,
                "El grupo tiene consumidores activos; detenlos antes de mover sus offsets.", List.of()));
    }

    @ExceptionHandler({KafkaNoDisponible.class, KafkaException.class})
    public ResponseEntity<RespuestaError> kafka(RuntimeException ex) {
        log.warn("Error al hablar con Kafka: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                .body(new RespuestaError(502, "no se pudo completar la operacion en Kafka: " + ex.getMessage(), List.of()));
    }
}
