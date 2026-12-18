package com.practice.kafka._04_reliability_and_json;

/**
 * Simple domain event serialized to JSON using Jackson.
 * (Written as a standard Java 11 POJO so it compiles on JDK 11 and JDK 20 alike.)
 */
public class OrderEvent {

    private String orderId;
    private String customerId;
    private double amount;
    private String status;
    private long timestamp;

    // Default constructor required by Jackson for deserialization
    public OrderEvent() {
    }

    public OrderEvent(String orderId, String customerId, double amount, String status, long timestamp) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.amount = amount;
        this.status = status;
        this.timestamp = timestamp;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public double getAmount() {
        return amount;
    }

    public void setAmount(double amount) {
        this.amount = amount;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "OrderEvent{" +
                "orderId='" + orderId + '\'' +
                ", customerId='" + customerId + '\'' +
                ", amount=" + amount +
                ", status='" + status + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }
}
