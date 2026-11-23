import { Inject, Injectable, OnApplicationBootstrap } from '@nestjs/common';
import { TOPICS } from '../../common/constants';
import { APP_CONFIG, type AppConfig } from '../../config/app.config';
import { KafkaConsumerService } from '../../kafka/kafka-consumer.service';
import { TransactionProcessor } from '../transaction.processor';

/** Wires `transaction.requested` to the processor. Contains no business logic. */
@Injectable()
export class TransactionConsumer implements OnApplicationBootstrap {
  constructor(
    @Inject(APP_CONFIG) private readonly config: AppConfig,
    private readonly consumers: KafkaConsumerService,
    private readonly processor: TransactionProcessor,
  ) {}

  async onApplicationBootstrap() {
    await this.consumers.subscribe({
      // The original group id was 'transaction-group ' (trailing space), a different group than the one documented.
      groupId: this.config.kafka.groupId,
      topics: [TOPICS.TRANSACTION_REQUESTED],
      handler: (msg) => this.processor.handle(msg),
    });
  }
}
