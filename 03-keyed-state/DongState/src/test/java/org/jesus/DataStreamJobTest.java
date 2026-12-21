package org.jesus;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

/** Test run of the balance tracker on a local, in-JVM Flink environment. */
class DataStreamJobTest {

    @Test
    void alertsWhenBalanceGoesNegative() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(2);

        DataStream<Transaction> transactions = env.fromData(
                new Transaction("A", 1_000),
                new Transaction("B", 200),
                new Transaction("A", -400),   // A = 600
                new Transaction("B", -300),   // B = -100 -> alert
                new Transaction("A", -700),   // A = -100 -> alert
                new Transaction("A", -50),    // A = -150, already negative: no alert
                new Transaction("C", 0),      // C = 0, not negative: no alert
                new Transaction("B", 100),    // B = 0
                new Transaction("B", -1));    // B = -1 -> alert again

        List<BalanceAlert> alerts = new ArrayList<>();
        try (CloseableIterator<BalanceAlert> it =
                DataStreamJob.overdraftAlerts(transactions).executeAndCollect("balance-test-run")) {
            it.forEachRemaining(alerts::add);
        }

        alerts.forEach(System.out::println);

        // Order is guaranteed per account only, so compare in a fixed order.
        alerts.sort(Comparator.comparing(BalanceAlert::getAccountId)
                .thenComparing(BalanceAlert::getBalance));
        assertEquals(
                List.of(
                        new BalanceAlert("A", -100, -700),
                        new BalanceAlert("B", -100, -300),
                        new BalanceAlert("B", -1, -1)),
                alerts);
    }
}
