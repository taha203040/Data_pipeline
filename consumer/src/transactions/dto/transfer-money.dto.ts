import { IsISO8601, IsNumber, IsOptional, IsUUID } from 'class-validator';

/** Shape of a `transaction.requested` event as sent by the producer service. */
export class TransferMoneyDto {
  @IsUUID()
  transactionId!: string;

  @IsUUID()
  eventId!: string;

  @IsUUID()
  userId!: string;

  @IsUUID()
  receiverId!: string;

  /** Business limits (<= 0, > max) are fraud rules, not schema errors. */
  @IsNumber({ allowNaN: false, allowInfinity: false, maxDecimalPlaces: 2 })
  amount!: number;

  @IsOptional()
  @IsISO8601()
  createdAt?: string;
}
