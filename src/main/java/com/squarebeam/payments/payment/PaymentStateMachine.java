package com.squarebeam.payments.payment;

public final class PaymentStateMachine {
    private PaymentStateMachine() {}

    public static boolean canTransition(PaymentState from, PaymentState to) {
        return switch (from) {
            case CREATING -> to == PaymentState.PENDING || to == PaymentState.CANCELED || to == PaymentState.REVIEW;
            case PENDING -> to == PaymentState.PAID || to == PaymentState.CANCELED || to == PaymentState.REVIEW;
            case REVIEW -> to == PaymentState.PENDING || to == PaymentState.PAID || to == PaymentState.CANCELED;
            case PAID, CANCELED -> false;
        };
    }
}
