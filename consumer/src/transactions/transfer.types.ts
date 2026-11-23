export type RejectionReason =
  | 'RATE_LIMIT_EXCEEDED'
  | 'INVALID_AMOUNT'
  | 'AMOUNT_LIMIT_EXCEEDED'
  | 'SELF_TRANSFER'
  | 'SENDER_NOT_FOUND'
  | 'RECEIVER_NOT_FOUND'
  | 'INSUFFICIENT_BALANCE';

/** Result of attempting a transfer. Business rejections are outcomes, not errors. */
export type TransferOutcome =
  | { status: 'succeeded' }
  | { status: 'rejected'; reason: RejectionReason }
  /** DB-level duplicate: another worker already applied this eventId. */
  | { status: 'duplicate' };
