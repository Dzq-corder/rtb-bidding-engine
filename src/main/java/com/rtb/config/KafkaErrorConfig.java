package com.rtb.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Kafka 消费失败兜底：重试 + 死信队列（DLT）。
 *
 * <p>背景：三个消费组原本靠「不 ack + 抛异常」让默认错误处理器重试约 10 次，
 * 耗尽后只记日志、丢弃消息 —— 等于失败事件悄悄丢了，无法追溯、无法补账。
 *
 * <p>本配置统一接管失败处理（ consumers 一行不用改，继续 throw 即可）：
 * <ol>
 *   <li>可重试异常（如写库暂时失败）：指数退避 3 次（1s→2s→4s），仍失败则投 DLT；</li>
 *   <li>不可重试异常（坏 JSON）：直接投 DLT，不做无意义重试；</li>
 *   <li>DLT 消息头自动带 kafka_original-topic/partition/offset 与异常信息，可追溯；</li>
 *   <li>投 DLT 成功后原消息位点才推进（不会卡死分区、也不会丢）。</li>
 * </ol>
 *
 * <p><b>注意</b>：这是「应用层的 DLT」—— Kafka 本身没有死信队列这个原生概念，
 * 就是另一个约定命名的普通 topic，靠 DeadLetterPublishingRecoverer 转发。
 * demo 用单一 DLT（{@code <topic>-dlt}），三个组共用，靠消息头区分来源；
 * 生产建议每组一个 DLT（recoverer 里按 header 的 consumer group 分流）。
 */
@Configuration
public class KafkaErrorConfig {

    /** 退避参数：1s → 2s → 4s，累计 7s 后再投死信。 */
    private static final long INITIAL_INTERVAL = 1_000L;
    private static final double MULTIPLIER = 2.0;
    private static final long MAX_ELAPSED = 7_000L;

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, String> template,
            @Value("${rtb.kafka.topic:bid_event}") String topic) {

        // destinationResolver：按「原 topic + 原分区」投到 <topic>-dlt，保序、保分区映射。
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                template,
                (ConsumerRecord<?, ?> rec, Exception ex) ->
                        new TopicPartition(topic + "-dlt", rec.partition()));

        // 指数退避：1s → 2s → 4s，累计 7s 后超限（第 4 次判定超过 MAX_ELAPSED）→ 投死信。
        // Spring 6.1 的 ExponentialBackOff 用 maxElapsedTime 控制总时长而非次数，
        // 效果等价「重试 3 次」：1+2+4=7s 内共 3 次退避，第 4 次 elapsed 超限即放弃。
        ExponentialBackOff backOff = new ExponentialBackOff(INITIAL_INTERVAL, MULTIPLIER);
        backOff.setMaxElapsedTime(MAX_ELAPSED);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        // 坏 JSON 重试也没用，直接进死信，别浪费 3 次退避
        handler.addNotRetryableExceptions(JsonProcessingException.class);
        return handler;
    }

    /**
     * 自定义容器工厂并挂载上面的错误处理器，覆盖 Spring Boot 自动配置的默认工厂。
     *
     * <p>bean 名必须是 {@code kafkaListenerContainerFactory}（自动配置带 @ConditionalOnMissingBean，
     * 同名 bean 会顶掉默认那个）。用 {@code configurer.configure()} 继承 yml 里的
     * ack-mode / max-poll-records 等全部配置，只额外加错误处理器。
     *
     * <p>消费者代码零改动：它们继续 @KafkaListener + @Transactional + throw，
     * 失败时被这个工厂统一接管。
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            DefaultErrorHandler kafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        return factory;
    }
}
