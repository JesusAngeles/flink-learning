package org.jesus;

/**
 * A bank transaction: a deposit (positive amount) or a withdrawal (negative amount) on one
 * account. Amounts are whole cents, so the balance arithmetic is exact.
 *
 * <p>Flink POJO: public class, public no-arg constructor, public getters/setters.
 */
public class Transaction {

    private String accountId;
    private long amount;

    /** Required by Flink for POJO serialization. */
    public Transaction() {}

    public Transaction(String accountId, long amount) {
        this.accountId = accountId;
        this.amount = amount;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public long getAmount() {
        return amount;
    }

    public void setAmount(long amount) {
        this.amount = amount;
    }

    @Override
    public String toString() {
        return "Transaction{accountId='" + accountId + "', amount=" + amount + "}";
    }
}
