package io.topupledger.ledger;

import java.time.Instant;

public record Wallet(long walletId, String clientId, String currency, long balance, Instant createdAt) {}
