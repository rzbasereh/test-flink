package org.example;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class FlinkDataStream {
    public void mapDataStream(StreamExecutionEnvironment env) {
        DataStream<String> text = env.fromElements("This is first", "This is second");
        SingleOutputStreamOperator<String> uppercase = text.map(String::toUpperCase);
        uppercase.print();

        try {
            env.execute();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
