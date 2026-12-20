package com.rtb.controller;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.rtb.common.ApiResponse;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * M6 消费组管理接口（演示第 6 步用）。
 *
 * <ul>
 *   <li>{@code POST /admin/consumer/pause} —— 暂停全部监听容器（模拟消费端故障）；</li>
 *   <li>{@code POST /admin/consumer/resume} —— 恢复全部监听容器；</li>
 *   <li>{@code GET /admin/kafka/lag?group=xxx} —— 查某消费组的积压（lag）分布，供大盘曲线。</li>
 * </ul>
 *
 * <p>暂停期间 {@code /bid} 主链路完全不受影响，事件在 broker 中堆积、lag 爬升，
 * 恢复后消费组从已提交位点继续重放——这正是"旁路解耦"的直观证据。
 */
@RestController
@RequestMapping("/admin")
public class ConsumerAdminController {

    private final KafkaListenerEndpointRegistry registry;
    private final String bootstrap;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topic;

    public ConsumerAdminController(KafkaListenerEndpointRegistry registry,
                                   @Value("${spring.kafka.bootstrap-servers}") String bootstrap,
                                   KafkaTemplate<String, String> kafkaTemplate,
                                   @Value("${rtb.kafka.topic:bid_event}") String topic) {
        this.registry = registry;
        this.bootstrap = bootstrap;
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    @PostMapping("/consumer/pause")
    public ApiResponse<Map<String, String>> pause() {
        registry.getAllListenerContainers().forEach(c -> c.pause());
        return ApiResponse.ok(Map.of("status", "paused"));
    }

    @PostMapping("/consumer/resume")
    public ApiResponse<Map<String, String>> resume() {
        registry.getAllListenerContainers().forEach(c -> c.resume());
        return ApiResponse.ok(Map.of("status", "resumed"));
    }

    @GetMapping("/kafka/lag")
    public ApiResponse<List<Map<String, Object>>> lag(@RequestParam String group) throws InterruptedException, ExecutionException {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        try (AdminClient admin = AdminClient.create(props)) {
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            Set<TopicPartition> tps = committed.keySet();
            Map<TopicPartition, OffsetSpec> specs = tps.stream()
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                    admin.listOffsets(specs).all().get();

            List<Map<String, Object>> out = new ArrayList<>();
            for (TopicPartition tp : tps) {
                long committedOff = committed.get(tp).offset();
                long endOff = ends.get(tp).offset();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("topic", tp.topic());
                row.put("partition", tp.partition());
                row.put("committed", committedOff);
                row.put("end", endOff);
                row.put("lag", endOff - committedOff);
                out.add(row);
            }
            return ApiResponse.ok(out);
        }
    }

    /**
     * 死信重放：把 DLT 里的消息重新投回原 topic，让消费组再处理一遍。
     *
     * <p>死信队列只保证「不丢、可追溯」，不保证「自动修好」——修好下游后必须重放才算闭环。
     * 用一次性 consumer 从 DLT 最早位点拉取，按消息头 {@code kafka_original-topic} 找原主题
     * （取不到则回退到配置的 topic），逐条同步发回，成功后再提交 DLT 位点。
     *
     * <p>demo 版：单次最多重放 {@code limit} 条、独立 group（from earliest），
     * 避免和正常消费组互相干扰；生产应做成后台任务 + 幂等标记，防止重复重放。
     */
    @PostMapping("/dlt/replay")
    public ApiResponse<Map<String, Object>> replayDlt(
            @RequestParam(defaultValue = "100") int limit) {

        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-replay-" + System.currentTimeMillis());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");

        int replayed = 0;
        try (Consumer<String, String> consumer =
                     new DefaultKafkaConsumerFactory<String, String>(props).createConsumer()) {
            consumer.subscribe(Collections.singletonList(topic + "-dlt"));
            while (replayed < limit) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    break;
                }
                for (ConsumerRecord<String, String> rec : records) {
                    if (replayed >= limit) {
                        break;
                    }
                    // 从死信消息头还原原主题；取不到就回退到配置的 topic
                    String originalTopic = topic;
                    Header h = rec.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
                    if (h != null && h.value() != null) {
                        originalTopic = new String(h.value(), StandardCharsets.UTF_8);
                    }
                    // 同步发回原主题：发成功才算重放成功，再提交 DLT 位点
                    kafkaTemplate.send(originalTopic, rec.key(), rec.value()).get();
                    replayed++;
                    consumer.commitSync(Collections.singletonMap(
                            new TopicPartition(rec.topic(), rec.partition()),
                            new OffsetAndMetadata(rec.offset() + 1L)));
                }
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("DLT 重放被中断", ie);
        } catch (ExecutionException ee) {
            throw new IllegalStateException("DLT 消息发回原主题失败", ee);
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("replayed", replayed);
        out.put("dltTopic", topic + "-dlt");
        return ApiResponse.ok(out);
    }
}
