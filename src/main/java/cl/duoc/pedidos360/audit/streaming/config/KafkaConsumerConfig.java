package cl.duoc.pedidos360.audit.streaming.config;

import cl.duoc.pedidos360.audit.streaming.InvalidEventException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.databind.json.JsonMapper;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Manejo de errores del consumidor. La configuración de conexión, deserialización y consumer group está en
 * application.yml ({@code spring.kafka.consumer.*} y {@code spring.kafka.listener.*}); aquí se define qué pasa
 * cuando un evento no se puede procesar, para que un mensaje defectuoso nunca detenga el consumo:
 * <ol>
 *   <li><b>Errores permanentes</b> (JSON inválido → {@code DeserializationException}; evento que no cumple el
 *   contrato → {@link InvalidEventException}): no se reintentan, van directo al Dead Letter Topic.</li>
 *   <li><b>Errores transitorios</b> (p. ej. la base de datos no responde): se reintentan con espera exponencial
 *   (1 s, 2 s, 4 s). Si siguen fallando, el evento va al DLT y el consumidor sigue con el siguiente.</li>
 * </ol>
 * El DLT es {@code <tópico>.DLT}, en la misma partición. El evento llega con headers que explican la falla
 * (tópico, partición y offset de origen, clase y mensaje de la excepción), y se puede inspeccionar y reprocesar.
 */
@Configuration
@EnableConfigurationProperties(StreamingProperties.class)
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger("pedidos360.kafka.errores");
    public static final String DLT_SUFFIX = ".DLT";

    /**
     * Serializadores del productor de DLT: el valor original puede llegar como bytes (no se pudo deserializar)
     * o como el DTO ya leído (falló el procesamiento); cada caso se reenvía con el serializador que corresponde.
     */
    @Bean
    DefaultKafkaProducerFactoryCustomizer deadLetterSerializers(JsonMapper jsonMapper) {
        return factory -> {
            @SuppressWarnings("unchecked")
            DefaultKafkaProducerFactory<String, Object> typed = (DefaultKafkaProducerFactory<String, Object>) factory;
            Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
            delegates.put(byte[].class, new ByteArraySerializer());
            delegates.put(String.class, new StringSerializer());
            delegates.put(Object.class, new JacksonJsonSerializer<>(jsonMapper).noTypeInfo());
            typed.setKeySerializer(new StringSerializer());
            typed.setValueSerializer(new DelegatingByTypeSerializer(delegates, true));
        };
    }

    /** Spring Boot aplica este manejador a todos los @KafkaListener del servicio. */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<?, ?> template, StreamingProperties props) {
        // Destino explícito <tópico>.DLT en la misma partición (los DLT los crea kafka-admin con 3 particiones;
        // los brokers no crean tópicos automáticamente).
        DeadLetterPublishingRecoverer deadLetter = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + DLT_SUFFIX, record.partition()));

        ExponentialBackOff backOff = new ExponentialBackOff(props.retry().initialInterval().toMillis(),
                props.retry().multiplier());
        backOff.setMaxInterval(props.retry().maxInterval().toMillis());
        backOff.setMaxAttempts(props.retry().attempts());

        DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
            Throwable cause = rootCause(ex);
            log.error("[DLT] {}-{}@{} key={} -> {}.DLT: {}: {}", record.topic(), record.partition(), record.offset(),
                    record.key(), record.topic(), cause.getClass().getSimpleName(), cause.getMessage());
            deadLetter.accept(record, ex);
        }, backOff);
        // DeserializationException, conversiones y similares ya vienen como no reintentables por defecto.
        handler.addNotRetryableExceptions(InvalidEventException.class);
        handler.setRetryListeners((record, ex, attempt) -> log.warn("[FALLO intento {}] {}-{}@{} key={}: {}",
                attempt, record.topic(), record.partition(), record.offset(), record.key(),
                rootCause(ex).getMessage()));
        return handler;
    }

    static Throwable rootCause(Throwable ex) {
        Throwable cause = ex;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause;
    }
}
