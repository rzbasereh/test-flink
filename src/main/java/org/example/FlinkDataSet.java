package org.example;

import org.apache.flink.api.common.operators.Order;
import org.apache.flink.api.java.DataSet;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;

import java.util.Arrays;
import java.util.List;

public class FlinkDataSet {
    // Filter & Reduce

    public void filterAndReduceDataSet(ExecutionEnvironment env) {
        DataSet<Integer> amounts = env.fromElements(1, 29, 40, 50);


        try {
            int threshold = 30;
            List<Integer> collect = amounts.filter(a -> a > threshold).reduce(Integer::sum).collect();
            System.out.println(collect.get(0));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // Map

    private static class Person {
        int age;
        String name;

        Person(int age, String name) {
            this.age = age;
            this.name = name;
        }
    }

    public void mapDataset(ExecutionEnvironment env) {
        DataSet<Person> persons = env.fromCollection(Arrays.asList(new Person(23, "Tom"), new Person(75, "Michael")));

        try {
            List<Integer> ages = persons.map(p -> p.age).collect();
            System.out.println(ages);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // Join

    private static class IdKeySelectorAddress implements KeySelector<Tuple3<Integer, String, String>, Integer> {
        @Override
        public Integer getKey(Tuple3<Integer, String, String> integerStringTuple3) {
            return integerStringTuple3.f0;
        }
    }

    private static class IdKeySelectorTransaction implements KeySelector<Tuple2<Integer, String>, Integer> {
        @Override
        public Integer getKey(Tuple2<Integer, String> integerStringTuple2) {
            return integerStringTuple2.f0;
        }
    }

    public void joinDataSet(ExecutionEnvironment env) {
        Tuple3<Integer, String, String> address = new Tuple3<>(1, "5th Avenue", "London");
        DataSet<Tuple3<Integer, String, String>> addresses = env.fromElements(address);

        Tuple2<Integer, String> firstTransaction = new Tuple2<>(1, "Transaction_1");
        Tuple2<Integer, String> secondTransaction = new Tuple2<>(2, "Transaction_2");
        DataSet<Tuple2<Integer, String>> transactions = env.fromElements(firstTransaction, secondTransaction);

        try {
            List<Tuple2<Tuple2<Integer, String>, Tuple3<Integer, String, String>>> joined = transactions.join(addresses).where(new IdKeySelectorTransaction()).equalTo(new IdKeySelectorAddress()).collect();
            System.out.println(joined);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // Sort

    private static class IdKeySelectorPerson  implements KeySelector<Tuple2<Integer, String>, Integer> {
        @Override
        public Integer getKey(Tuple2<Integer, String> integerStringTuple2) {
            return integerStringTuple2.f0;
        }
    }

    public void sortDataSet(ExecutionEnvironment env) {
        Tuple2<Integer, String> firstPerson = new Tuple2<>(1, "Tom");
        Tuple2<Integer, String> secondPeron = new Tuple2<>(2, "Scott");
        Tuple2<Integer, String> thirdPeron = new Tuple2<>(3, "Jack");

        DataSet<Tuple2<Integer, String>> persons = env.fromElements(secondPeron, thirdPeron, firstPerson);

        try {
            List<Tuple2<Integer, String>> sorted = persons.sortPartition(new IdKeySelectorPerson(), Order.DESCENDING).collect();
            System.out.println(sorted);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
