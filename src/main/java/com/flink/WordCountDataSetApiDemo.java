package com.flink;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.operators.AggregateOperator;
import org.apache.flink.api.java.operators.DataSource;
import org.apache.flink.api.java.operators.FlatMapOperator;
import org.apache.flink.api.java.operators.UnsortedGrouping;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

public class WordCountDataSetApiDemo {

    public static void main(String[] args) throws Exception {
        // 1.创建执行环境
        final ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();
        // 2.从文件读取数据
        final DataSource<String> dataSource = env.readTextFile("input/words.txt");
        // 3.转换数据格式
        final FlatMapOperator<String, Tuple2<String, Integer>> tuple2FlatMapOperator = dataSource.flatMap(new FlatMapFunction<String, Tuple2<String, Integer>>() {
            @Override
            public void flatMap(String s, Collector<Tuple2<String, Integer>> collector) throws Exception {
                for (String s1 : s.split(" ")) {
                    collector.collect(new Tuple2<>(s1, 1));
                }
            }
        });
        // 4.分组
        final UnsortedGrouping<Tuple2<String, Integer>> groupBy = tuple2FlatMapOperator.groupBy(0);
        // 5.聚合
        final AggregateOperator<Tuple2<String, Integer>> sum = groupBy.sum(1);
        // 6.输出
        sum.print();
    }
}
