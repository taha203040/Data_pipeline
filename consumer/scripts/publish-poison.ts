import { randomUUID } from 'crypto';
import { Kafka, logLevel } from 'kafkajs';

const TOPIC = 'transaction.requested';

async function main(): Promise<void> {
  const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
  const kafka = new Kafka({
    clientId: 'dlq-smoke-publisher',
    brokers,
    logLevel: logLevel.NOTHING,
    retry: { retries: 3, initialRetryTime: 300 },
  });
  const producer = kafka.producer();
  await producer.connect();

  const valid = {
    transactionId: randomUUID(),
    eventId: randomUUID(),
    userId: randomUUID(),
    receiverId: randomUUID(),
    amount: 5,
  };
  const values = [
    '{this is not json', // MALFORMED_JSON
    JSON.stringify({ ...valid, userId: 'not-a-uuid' }), // INVALID_PAYLOAD
    '[1,2,3]', // INVALID_PAYLOAD
  ];

  await producer.send({
    topic: TOPIC,
    messages: values.map((value) => ({ key: randomUUID(), value })),
  });
  await producer.disconnect();
  console.log(`Published ${values.length} poison messages to ${TOPIC}`);
}

main().catch((err: unknown) => {
  console.error('Failed to publish poison messages:', err);
  process.exit(1);
});
