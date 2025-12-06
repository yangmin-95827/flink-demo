package com.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.operators.AggregateOperator;
import org.apache.flink.api.java.operators.DataSource;
import org.apache.flink.api.java.operators.FlatMapOperator;
import org.apache.flink.api.java.operators.UnsortedGrouping;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class WordCountStreamApiFileSourceDemo {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.getExecutionEnvironment();
        final FileSource.FileSourceBuilder<String> sourceBuilder = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path("input/words.txt"));

        final SingleOutputStreamOperator<Tuple2<String,Long>> streamOperator =
                environment.fromSource(sourceBuilder.build(), WatermarkStrategy.noWatermarks(), "你喜欢就好了")
                .flatMap(((String s,Collector<Tuple2<String,Long>> collector) -> {
                    for (String s1 : s.split(" ")) {
                        collector.collect(new Tuple2<>(s1, 1L));
                    }
                }))
                .returns(Types.TUPLE(Types.STRING, Types.LONG));

        streamOperator.keyBy((x) -> x.f0)
                .sum(1)
                .print();

        environment.execute();

    }
}
