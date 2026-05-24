package org.myorg.quickstart;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.myorg.data.SensorRecord;
import org.myorg.helpers.CountWindowFunction;
import org.myorg.helpers.StatsWindowFunction;

import java.time.Duration;

public class DataStreamJob {

    private static final long WINDOW_SIZE_MS = 10_000L;
    private static final long WINDOW_SLIDE_MS = 5_000L;

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("sensors")
                .setGroupId("flink-homework-group")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> rawStream = env.fromSource(source,
                WatermarkStrategy.noWatermarks(),
                "Kafka Source");

        ObjectMapper mapper = new ObjectMapper();

        DataStream<SensorRecord> sensorStream = rawStream
                .map(value -> mapper.readValue(value, SensorRecord.class))
                .returns(SensorRecord.class)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy
                                .<SensorRecord>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((record, ts) -> record.timestamp)
                );

        DataStream<String> results1 = sensorStream
                .keyBy(record -> record.key)
                .window(SlidingEventTimeWindows.of(Time.milliseconds(WINDOW_SIZE_MS), Time.milliseconds(WINDOW_SLIDE_MS)))
                .process(new CountWindowFunction());

        DataStream<String> results2 = sensorStream
                .keyBy(record -> record.key)
                .window(SlidingEventTimeWindows.of(Time.milliseconds(WINDOW_SIZE_MS), Time.milliseconds(WINDOW_SLIDE_MS)))
                .process(new StatsWindowFunction());

        KafkaSink<String> results1Sink = KafkaSink.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic("results1")
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        KafkaSink<String> results2Sink = KafkaSink.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic("results2")
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        results1.sinkTo(results1Sink);
        results2.sinkTo(results2Sink);

        env.execute("RNMP Homework 1 – Kafka Sensors Windows");
    }
}
