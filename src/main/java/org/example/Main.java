package org.example;

public class Main {
    public static void main(String[] args) {
//        ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();
//        FlinkDataSet flinkDataSet = new FlinkDataSet();

//        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
//        FlinkDataStream flinkDataStream = new FlinkDataStream();

        FlinkKafka flinkKafka = new FlinkKafka();
        flinkKafka.capitalize();
    }
}

