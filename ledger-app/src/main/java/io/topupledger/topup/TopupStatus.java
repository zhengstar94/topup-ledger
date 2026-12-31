package io.topupledger.topup;

/** There is deliberately no UNKNOWN state: an unanswered order simply stays PENDING. */
public enum TopupStatus { PENDING, SUCCEEDED, FAILED }
