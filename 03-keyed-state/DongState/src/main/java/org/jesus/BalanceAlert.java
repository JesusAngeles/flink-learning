package org.jesus;

import java.util.Objects;

/** Emitted when an account's running balance drops below zero. */
public class BalanceAlert {

    private String accountId;
    private long balance;
    private long triggeringAmount;

    /** Required by Flink for POJO serialization. */
    public BalanceAlert() {}

    public BalanceAlert(String accountId, long balance, long triggeringAmount) {
        this.accountId = accountId;
        this.balance = balance;
        this.triggeringAmount = triggeringAmount;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public long getBalance() {
        return balance;
    }

    public void setBalance(long balance) {
        this.balance = balance;
    }

    public long getTriggeringAmount() {
        return triggeringAmount;
    }

    public void setTriggeringAmount(long triggeringAmount) {
        this.triggeringAmount = triggeringAmount;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof BalanceAlert)) {
            return false;
        }
        BalanceAlert that = (BalanceAlert) o;
        return balance == that.balance
                && triggeringAmount == that.triggeringAmount
                && Objects.equals(accountId, that.accountId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(accountId, balance, triggeringAmount);
    }

    @Override
    public String toString() {
        return "ALERT: account " + accountId + " is overdrawn, balance=" + balance
                + " (after transaction of " + triggeringAmount + ")";
    }
}
