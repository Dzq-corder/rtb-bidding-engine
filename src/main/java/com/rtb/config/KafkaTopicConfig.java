package com.rtb.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * M6 主题声明。应用启动时由 Spring Kafka 的 {@code KafkaAdmin} 自动建主题，
 * 避免依赖 broker 的默认自动建主题（其分区数会退化为 1，无法体现按 adId 分区）。
 */
@Configuration
public class KafkaTopicConfig {

  @Bean
  public NewTopic bidEventTopic(@Value("${rtb.kafka.topic:bid_event}") String topic,
                                 @Value("${rtb.kafka.partitions:3}") int partitions) {
    // 单节点 demo：replicas=1。生产环境应改为 RF=3 + min.insync.replicas=2（详见 metrics 文档说明）
    return TopicBuilder.name(topic)
            .partitions(partitions)
            .replicas(1)
            .build();
  }

  /**
   * 死信主题：消费失败重试耗尽后的消息投递到这里，不丢、可追溯、可重放。
   *
   * <p>分区数必须与原主题一致：DeadLetterPublishingRecoverer 按「原分区」投递
   * （topic-partition 映射保持一致），分区数不足会直接抛异常。
   * demo 用单一 DLT（三个消费组共用，靠消息头里 kafka_original-* 区分来源）；
   * 生产建议每组一个 DLT，见 KafkaErrorConfig 注释。
   */
  @Bean
  public NewTopic bidEventDlt(@Value("${rtb.kafka.topic:bid_event}") String topic,
                              @Value("${rtb.kafka.partitions:3}") int partitions) {
    return TopicBuilder.name(topic + "-dlt")
            .partitions(partitions)
            .replicas(1)
            .build();
  }
}
