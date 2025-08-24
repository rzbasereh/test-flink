package org.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class FlinkKafka {
    private final String sourceTopic = "sourceTopic";
    private final String sinkTopic = "sinkTopic";
    private final String bootstrapServers = "localhost:9092";
    private final String groupId = "consumerGroup";

    public void capitalize() {
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> kafkaSource = createKafkaSource();
        KafkaSink<String> kafkaSink = createKafkaSink();

        DataStream<String> stringInputStream = environment.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka source");
        DataStream<String> capitalizeStringInputStream = stringInputStream.map(String::toUpperCase);
        capitalizeStringInputStream.sinkTo(kafkaSink);
        try {
            environment.execute();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

    }


    private KafkaSource<String> createKafkaSource() {
        return KafkaSource.<String>builder().setBootstrapServers(this.bootstrapServers).setGroupId(this.groupId).setTopics(this.sourceTopic).setStartingOffsets(OffsetsInitializer.latest()).setValueOnlyDeserializer(new SimpleStringSchema()).build();
    }

    private KafkaSink<String> createKafkaSink() {
        return KafkaSink.<String>builder().setBootstrapServers(this.bootstrapServers).setRecordSerializer(KafkaRecordSerializationSchema.<String>builder().setTopic(this.sinkTopic).setValueSerializationSchema(new SimpleStringSchema()).build()).setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE).build();
    }
}
