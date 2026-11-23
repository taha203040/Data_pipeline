import { Global, Module } from '@nestjs/common';
import { KafkaClient } from './kafka.client';
import { KafkaConsumerService } from './kafka-consumer.service';
import { KafkaProducerService } from './kafka-producer.service';

@Global()
@Module({
  providers: [KafkaClient, KafkaProducerService, KafkaConsumerService],
  exports: [KafkaClient, KafkaProducerService, KafkaConsumerService],
})
export class KafkaModule {}
