import { Column, Entity, PrimaryGeneratedColumn } from 'typeorm';

@Entity('users')
export class User {
  @PrimaryGeneratedColumn('uuid')
  id!: string;

  /** NUMERIC(20,2) - the original `@Column() number` created an INTEGER column. */
  @Column({ type: 'numeric', precision: 20, scale: 2, default: 0 })
  balance!: string;

  @Column()
  name!: string;
}
