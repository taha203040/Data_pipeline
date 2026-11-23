import { Column, CreateDateColumn, Entity, PrimaryColumn } from 'typeorm';

/**
 * Durable idempotency record. The primary key is the eventId itself, so the
 * database - not just Redis - guarantees an event is applied at most once.
 */
@Entity('processed_events')
export class ProcessedEvent {
  @PrimaryColumn({ name: 'event_id', type: 'uuid' })
  eventId!: string;

  @Column({ type: 'varchar', length: 32, default: 'processing' })
  outcome!: string;

  @CreateDateColumn({ name: 'processed_at' })
  processedAt!: Date;
}
