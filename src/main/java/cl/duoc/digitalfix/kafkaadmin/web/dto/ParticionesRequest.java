package cl.duoc.digitalfix.kafkaadmin.web.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/** PUT /topics/{nombre}/partitions: {"total": 6}. Kafka solo permite aumentar. */
public record ParticionesRequest(@NotNull(message = "es obligatorio") @Min(value = 1, message = "al menos 1") Integer total) {
}
