import { Test } from '@nestjs/testing';
import { INestApplication, ValidationPipe } from '@nestjs/common';
import request from 'supertest';
import { randomUUID } from 'crypto';
import { AppModule } from '../src/app.module';
import { KafkaClient } from '../src/kafka/kafka.client';
import { KafkaProducerService } from '../src/kafka/kafka-producer.service';
import { KafkaConsumerService } from '../src/kafka/kafka-consumer.service';

describe('producer app', () => {
  let app: INestApplication;
  const sent: any[] = [];
  beforeAll(async () => {
    const mod = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(KafkaClient)
      .useValue({ ping: async () => undefined, admin: () => ({}) })
      .overrideProvider(KafkaProducerService)
      .useValue({
        send: async (topic: string, key: string, value: any) =>
          void sent.push({ topic, key, value }),
      })
      .overrideProvider(KafkaConsumerService)
      .useValue({
        subscribe: async () => undefined,
        status: () => ({}),
        subscriptions: () => [],
      })
      .compile();
    app = mod.createNestApplication();
    app.useGlobalPipes(
      new ValidationPipe({ whitelist: true, transform: true }),
    );
    await app.init();
  });
  afterAll(() => app.close());

  it('202 + server-generated ids; client-supplied ids are ignored', async () => {
    const res = await request(app.getHttpServer())
      .post('/transactions')
      .send({
        userId: randomUUID(),
        receiverId: randomUUID(),
        amount: 12.5,
        eventId: 'evil',
      })
      .expect(202);
    expect(res.body.status).toBe('pending');
    expect(sent[0].topic).toBe('transaction.requested');
    expect(sent[0].value.eventId).not.toBe('evil');
    expect(sent[0].key).toBe(res.body.transactionId);
  });
  it.each([
    [{ userId: 'x', receiverId: randomUUID(), amount: 1 }],
    [{ userId: randomUUID(), receiverId: randomUUID(), amount: -3 }],
    [{ userId: randomUUID(), receiverId: randomUUID(), amount: 1.234 }],
  ])('400 on invalid body %#', async (b) => {
    await request(app.getHttpServer())
      .post('/transactions')
      .send(b)
      .expect(400);
  });
  it('health + metrics', async () => {
    await request(app.getHttpServer()).get('/health/ready').expect(200);
    const m = await request(app.getHttpServer()).get('/metrics').expect(200);
    expect(m.text).toMatch(
      /transactions_requested_total\{result="accepted",service="producer-service"\} 1/,
    );
    expect(m.text).toMatch(
      /http_requests_total\{method="POST",route="\/transactions",status="202"/,
    );
  });
});
