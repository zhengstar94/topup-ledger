package io.topupledger.transfer;

import java.time.Instant;

public record TransferView(long transferId, String transferReference, long fromWalletId, long toWalletId,
                           long amount, String currency, String status, Instant createdAt) {}
