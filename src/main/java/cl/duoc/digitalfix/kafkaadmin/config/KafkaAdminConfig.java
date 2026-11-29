package cl.duoc.digitalfix.kafkaadmin.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * AdminClient de Kafka. Toma la conexion de spring.kafka (bootstrap servers,
 * client-id y spring.kafka.admin.properties) a traves del KafkaAdmin que arma
 * Spring Boot, asi no se repite configuracion. Spring lo cierra al apagar el
 * servicio (destroyMethod = close).
 */
@Configuration
public class KafkaAdminConfig {

    @Bean(destroyMethod = "close")
    public AdminClient adminClient(KafkaAdmin kafkaAdmin) {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }
}
