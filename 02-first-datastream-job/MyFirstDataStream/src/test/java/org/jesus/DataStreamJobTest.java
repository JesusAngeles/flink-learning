package org.jesus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

/** Test run of the adults filter on a local, in-JVM Flink environment. */
class DataStreamJobTest {

    @Test
    void personIsAdultOnlyWhenOlderThan18() {
        assertTrue(new Person("Old enough", 19).isAdult());
        assertFalse(new Person("Exactly 18", 18).isAdult());
        assertFalse(new Person("Kid", 7).isAdult());
    }

    @Test
    void jobKeepsOnlyAdultNames() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);

        DataStream<Person> people = env.fromData(
                new Person("Maria", 25),
                new Person("Juan", 17),
                new Person("Jose", 40),
                new Person("Ana", 18),
                new Person("Pedro", 63));

        List<String> adults = new ArrayList<>();
        try (CloseableIterator<String> it =
                DataStreamJob.adultNames(people).executeAndCollect("adults-test-run")) {
            it.forEachRemaining(adults::add);
        }

        System.out.println("Adults: " + adults);

        Collections.sort(adults);
        assertEquals(List.of("Jose", "Maria", "Pedro"), adults);
    }
}
