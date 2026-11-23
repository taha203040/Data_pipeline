import { Injectable } from '@nestjs/common';
import { DataSource, EntityManager } from 'typeorm';
import { TransferMoneyDto } from './dto/transfer-money.dto';
import { TransferOutcome } from './transfer.types';

const toCents = (value: string | number) => Math.round(Number(value) * 100);

/**
 * Moves money inside a single database transaction.
 *
 *  1. INSERT processed_events ... ON CONFLICT DO NOTHING   -> durable idempotency
 *  2. SELECT both users FOR UPDATE ordered by id           -> no lost updates, no deadlocks
 *  3. validate balance, UPDATE both rows with SQL arithmetic (no float maths on balances)
 *
 * Fixes vs. the original: an insufficient balance / unknown user no longer
 * commits and reports success, and a DB-level duplicate no longer keeps using a
 * transaction it had already rolled back.
 */
@Injectable()
export class TransferService {
  constructor(private readonly dataSource: DataSource) {}

  execute(dto: TransferMoneyDto): Promise<TransferOutcome> {
    return this.dataSource.transaction((manager) => this.run(manager, dto));
  }

  private async run(
    manager: EntityManager,
    dto: TransferMoneyDto,
  ): Promise<TransferOutcome> {
    const inserted: Array<{ event_id: string }> = await manager.query(
      `INSERT INTO processed_events (event_id, outcome) VALUES ($1, 'processing')
       ON CONFLICT (event_id) DO NOTHING RETURNING event_id`,
      [dto.eventId],
    );
    if (inserted.length === 0) return { status: 'duplicate' };

    const senderId = dto.userId.toLowerCase();
    const receiverId = dto.receiverId.toLowerCase();

    const rows: Array<{ id: string; balance: string }> = await manager.query(
      `SELECT id, balance FROM users WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE`,
      [[senderId, receiverId]],
    );
    const sender = rows.find((r) => r.id === senderId);
    const receiver = rows.find((r) => r.id === receiverId);

    let outcome: TransferOutcome;
    if (!sender) outcome = { status: 'rejected', reason: 'SENDER_NOT_FOUND' };
    else if (!receiver)
      outcome = { status: 'rejected', reason: 'RECEIVER_NOT_FOUND' };
    else if (toCents(sender.balance) < toCents(dto.amount)) {
      outcome = { status: 'rejected', reason: 'INSUFFICIENT_BALANCE' };
    } else {
      const amount = dto.amount.toFixed(2);
      await manager.query(
        `UPDATE users SET balance = balance - $1::numeric WHERE id = $2`,
        [amount, senderId],
      );
      await manager.query(
        `UPDATE users SET balance = balance + $1::numeric WHERE id = $2`,
        [amount, receiverId],
      );
      outcome = { status: 'succeeded' };
    }

    await manager.query(
      `UPDATE processed_events SET outcome = $2 WHERE event_id = $1`,
      [
        dto.eventId,
        outcome.status === 'rejected'
          ? `rejected:${outcome.reason}`
          : outcome.status,
      ],
    );
    return outcome;
  }
}
