package org.jesus;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Flink job that keeps only adults from a stream of {@link Person} and prints their names.
 *
 * <p>The transformation lives in {@link #adultNames(DataStream)} so tests can reuse it with
 * their own input data.
 */
public class DataStreamJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Person> people = env.fromData(
                new Person("Alice", 34),
                new Person("Bob", 12),
                new Person("Carol", 19),
                new Person("Dave", 18),
                new Person("Eve", 45));

        adultNames(people).print();

        env.execute("Adults filter");
    }

    /** Filters the stream down to adults and maps each one to their name. */
    public static DataStream<String> adultNames(DataStream<Person> people) {
        return people
                .filter(Person::isAdult)
                .name("filter-adults")
                .map(Person::getName)
                .name("to-name");
    }
}
