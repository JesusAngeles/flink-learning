package org.jesus;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Flink job that tracks a running balance per bank account and prints an alert whenever an
 * account's balance goes negative.
 *
 * <p>The pipeline lives in {@link #overdraftAlerts(DataStream)} so tests can reuse it with
 * their own input data.
 */
public class DataStreamJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<Transaction> transactions = env.fromData(
                new Transaction("ACC-1", 10_000),
                new Transaction("ACC-2", 5_000),
                new Transaction("ACC-1", -3_000),
                new Transaction("ACC-2", -7_500),  // ACC-2: 5000 - 7500 = -2500 -> alert
                new Transaction("ACC-3", -100),    // ACC-3: new account, 0 - 100 -> alert
                new Transaction("ACC-1", -8_000),  // ACC-1: 7000 - 8000 = -1000 -> alert
                new Transaction("ACC-1", -500),    // ACC-1: still negative, no new alert
                new Transaction("ACC-2", 3_000),   // ACC-2: back to 500
                new Transaction("ACC-2", -1_000)); // ACC-2: 500 - 1000 = -500 -> alert again

        overdraftAlerts(transactions).print();

        env.execute("Account balance alerts");
    }

    /** Keys transactions by account and emits an alert when an account's balance goes negative. */
    public static DataStream<BalanceAlert> overdraftAlerts(DataStream<Transaction> transactions) {
        return transactions
                .keyBy(Transaction::getAccountId)
                .process(new BalanceTracker())
                .name("balance-tracker");
    }
}
