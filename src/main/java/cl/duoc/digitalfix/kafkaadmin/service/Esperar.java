package cl.duoc.digitalfix.kafkaadmin.service;

import cl.duoc.digitalfix.kafkaadmin.error.KafkaNoDisponible;
import org.apache.kafka.common.KafkaFuture;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Las operaciones del AdminClient son asincronas (KafkaFuture). Aqui se espera
 * el resultado con un limite y se desenvuelve la excepcion real de Kafka para
 * que el manejador de errores la traduzca a un codigo HTTP.
 */
final class Esperar {

    private Esperar() {
    }

    static <T> T resultado(KafkaFuture<T> futuro, Duration limite) {
        try {
            return futuro.get(limite.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            Throwable causa = e.getCause();
            if (causa instanceof RuntimeException r) {
                throw r;
            }
            throw new KafkaNoDisponible("Kafka respondio con un error: " + causa.getMessage(), causa);
        } catch (TimeoutException e) {
            throw new KafkaNoDisponible("Kafka no respondio en " + limite.toSeconds() + " s.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaNoDisponible("Se interrumpio la espera a Kafka.", e);
        }
    }
}
