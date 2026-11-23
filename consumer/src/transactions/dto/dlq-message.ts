export type DlqReason =
  'MALFORMED_JSON' | 'INVALID_PAYLOAD' | 'PROCESSING_FAILED' | 'PUBLISH_FAILED';

/** Envelope written to `DLQ.transaction`. Keeps the raw payload so it can be replayed byte for byte. */
export interface DlqMessage {
  eventId: string | null;
  transactionId: string | null;
  reason: DlqReason;
  error: { name: string; message: string };
  attempts: number;
  source: { topic: string; partition: number; offset: string };
  /** Original message value exactly as received. */
  payload: string;
  service: string;
  failedAt: string;
}
