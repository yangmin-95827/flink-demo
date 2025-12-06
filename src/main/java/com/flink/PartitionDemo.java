package com.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class PartitionDemo {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();

        final KafkaSource<String> testFirst = KafkaSource.<String>builder()
                .setBootstrapServers("192.168.3.46:9092")
                .setGroupId("flink-groupId-2")
                .setTopics("test_first")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setStartingOffsets(OffsetsInitializer.earliest())
//                .setStartingOffsets(OffsetsInitializer.timestamp(new Date().getTime() - 24 * 3600 * 100))
                .build();

        environment.fromSource(testFirst, WatermarkStrategy.noWatermarks(),"kafka-link")
                .flatMap((String s, Collector<Tuple3<String,String,Long>> collector) -> {
                    if(s.contains("Kafka")){
                        collector.collect(new Tuple3<>("kafka",s, 1L));
                    } else if (s.contains("xxxxx")){
                        collector.collect(new Tuple3<>("xxxxx",s, 1L));
                    } else {
                        collector.collect(new Tuple3<>("other",s, 1L));
                    }
                })
                .returns(Types.TUPLE(Types.STRING,Types.STRING,Types.LONG))
                // 分区是为了解决数据倾斜的问题
                .shuffle()// 随机分区
                .rebalance()// 轮询分区
                .rescale()// 局部轮询，比rebalance高校
                .broadcast()// 广播分区
                .global()//全局 全部发向第一个子任务
                .print();


        environment.executeAsync();
    }
}
