package com.flink;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStreamSink;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class WordCountStreamApiBySocketDemo {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        final DataStreamSource<String> streamSource = env.socketTextStream("192.168.3.46", 7777);
        final SingleOutputStreamOperator<Tuple2<String, Long>> streamOperator =
                streamSource.flatMap((String s,Collector<Tuple2<String,Long>> collector) ->{
                    for (String s1 : s.split(" ")) {
                        collector.collect(new Tuple2<>(s1, 1L));
                    }
                }).returns(Types.TUPLE(Types.STRING,Types.LONG));

        final DataStreamSink<Tuple2<String, Long>> print = streamOperator
                .keyBy((v) -> v.f0)
                .sum(1)
                .print();

        env.execute();
    }
}
