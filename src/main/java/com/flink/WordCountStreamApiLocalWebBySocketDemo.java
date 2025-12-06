package com.flink;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class WordCountStreamApiLocalWebBySocketDemo {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(new Configuration());
        env.setParallelism(2);
        final DataStreamSource<String> streamSource = env.socketTextStream("192.168.3.46", 7777);
        final SingleOutputStreamOperator<Tuple2<String, Long>> streamOperator =
                streamSource.flatMap((String s,Collector<String> collector) ->{
                    for (String s1 : s.split(" ")) {
                        collector.collect(s1);
                    }
                })
                .returns(Types.STRING)
                .map(s -> new Tuple2<>(s, 1L))
                .returns(Types.TUPLE(Types.STRING,Types.LONG))
                .startNewChain(); // 开启新的算子链

        final DataStreamSink<Tuple2<String, Long>> print = streamOperator
//                .disableChaining() // 设置前面的算子禁用算子连
//                .setParallelism(1) // 设置前面的算子并行度
                .keyBy((v) -> v.f0)
                .sum(1)
                .print();

        env.execute();
    }
}
