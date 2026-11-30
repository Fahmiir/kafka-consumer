package com.example.consumer.dto;

public class OrderCreatedEvent {

    private Long orderId;
    private String product;

    public OrderCreatedEvent() {
    }

    public OrderCreatedEvent(Long orderId, String product) {
        this.orderId = orderId;
        this.product = product;
    }

    public Long getOrderId() {
        return orderId;
    }
    public String getProduct() {
        return product;
    }

}
