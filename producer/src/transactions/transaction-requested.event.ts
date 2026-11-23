export interface TransactionRequestedEvent {
  transactionId: string;
  eventId: string;
  userId: string;
  receiverId: string;
  amount: number;
  createdAt: string;
}
