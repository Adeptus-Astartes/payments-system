package com.squarebeam.payments.provider;

import java.util.UUID;

public enum ProviderOperation {
    CREATE("create:"),
    CANCEL("cancel:");

    private final String keyPrefix;

    ProviderOperation(String keyPrefix) {
        this.keyPrefix = keyPrefix;
    }

    public String keyFor(UUID paymentId) {
        return keyPrefix + paymentId;
    }
}
