package io.github.hoangduoc0603.commercehub.order.common;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * @author duochv on 12/10/26 10:07
 */

@Configuration
public class KafkaErrorConfig {

    @Bean
    public DefaultErrorHandler errorHandler(ProducerFactory<?, ?> producerFactory) {
        Map<String, Object> producerProps = producerFactory.getConfigurationProperties();

        // Template cho byte gốc
        KafkaTemplate<String, byte[]> bytesTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(producerProps,
                        new StringSerializer(), new ByteArraySerializer()));

        // Template cho object đã parse
        KafkaTemplate<String, Object> jsonTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(producerProps,
                        new StringSerializer(), new JacksonJsonSerializer<>().noTypeInfo()));

        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);
        // Spec G1: DLT là <topic>.<group>-dlt (channel.orders.order-dlt), cùng partition với record gốc. Mặc định của
        // recoverer là <topic>-dlt: topic đó không có, producer chờ metadata 60 s mỗi record và consumer đứng.
        var recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, ex) -> new TopicPartition(record.topic() + ".order-dlt", record.partition()));
        // Spec G1: backoff mũ 1 s → 60 s, tổng khoảng 5 phút rồi DLT. Thiếu maxElapsedTime thì retry không bao giờ dừng.
        var backoff = new ExponentialBackOff(1000L, 2.0);
        backoff.setMaxInterval(60_000L);
        backoff.setMaxElapsedTime(5 * 60_000L);
        var handler = new DefaultErrorHandler(recoverer, backoff);
        // Bảng "Phân loại lỗi" (case 1): mặc định KHÔNG retry, chỉ retry lỗi tạm thời đã liệt kê; còn lại DLT ngay
        // (dữ liệu sai, JSON hỏng, bug như NPE hay EmptyResultDataAccessException).
        handler.defaultFalse();
        handler.addRetryableExceptions(
                // lock_timeout (55P03) chỉ thành CannotAcquireLockException nhờ src/main/resources/sql-error-codes.xml;
                // thiếu file đó Spring ném UncategorizedSQLException và event vào DLT ngay.
                TransientDataAccessException.class,          // lock_timeout, deadlock, query timeout
                DataAccessResourceFailureException.class,    // mất kết nối giữa câu SQL (Spring xếp NonTransient)
                CannotCreateTransactionException.class       // không lấy được connection lúc mở transaction
        );
        return handler;
    }
}
