package cl.duoc.digitalfix.kafkaadmin;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Administrador de Kafka de DigitalFix: topicos, configuraciones, particiones
 * y consumer groups (offsets y lag) por API REST. Solo es alcanzable desde la
 * red interna; desde el navegador se llega por el BFF con rol ADMIN.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class MsDigitalfixKafkaadminApplication {

    public static void main(String[] args) {
        SpringApplication.run(MsDigitalfixKafkaadminApplication.class, args);
    }
}
