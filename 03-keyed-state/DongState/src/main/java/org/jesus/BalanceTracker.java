package org.jesus;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Keeps a running balance per account in keyed {@link ValueState} and emits a
 * {@link BalanceAlert} when a balance goes negative.
 *
 * <p>Because the stream is keyed by account id, Flink scopes the state to the current key:
 * {@code balance.value()} always returns the balance of the account of the transaction being
 * processed.
 *
 * <p>An alert is emitted only on the transition from non-negative to negative, not again for
 * further withdrawals while the account is still overdrawn. Once the balance is back at zero
 * or above, the next drop below zero alerts again.
 */
public class BalanceTracker extends KeyedProcessFunction<String, Transaction, BalanceAlert> {

    private transient ValueState<Long> balance;

    @Override
    public void open(OpenContext openContext) {
        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("balance", Types.LONG);
        balance = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(Transaction tx, Context ctx, Collector<BalanceAlert> out)
            throws Exception {
        Long current = balance.value(); // null the first time this account is seen
        long before = current == null ? 0L : current;
        long after = before + tx.getAmount();

        balance.update(after);

        if (before >= 0 && after < 0) {
            out.collect(new BalanceAlert(ctx.getCurrentKey(), after, tx.getAmount()));
        }
    }
}
