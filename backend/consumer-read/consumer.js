// backend/consumer-read/consumer.js
import express from 'express';
import cors from 'cors';
import { Kafka } from 'kafkajs';

const app = express();
app.use(cors());
app.use(express.json());

const KAFKA_BROKERS = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];
const TOPIC = process.env.KAFKA_TOPIC || 'employees';
const GROUP_ID = process.env.KAFKA_GROUP_ID || 'employee-read-group';
const PORT = process.env.PORT ? Number(process.env.PORT) : 5000;

const kafka = new Kafka({
  clientId: 'employee-consumer',
  brokers: KAFKA_BROKERS
});

const consumer = kafka.consumer({ groupId: GROUP_ID });

// in-memory read model: Map<id, employee>
const employees = new Map();

// optional: track processed event ids for very basic idempotency (in-memory)
const processedEventIds = new Set();

async function startConsumer() {
  try {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });
    console.log('Consumer subscribed to', TOPIC);
  } catch (err) {
    console.error('Failed to connect/subscribe consumer:', err);
    // continue — consumer.run will likely fail; in production you may want to exit
  }

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const value = message.value?.toString();
        if (!value) return;
        const ev = JSON.parse(value);

        // basic idempotency: skip if we've seen eventId
        if (ev.eventId && processedEventIds.has(ev.eventId)) {
          // skip duplicate
          return;
        }

        switch (ev.action) {
          case 'EMPLOYEE_CREATED': {
            const e = ev.employee;
            employees.set(e.id, e);
            console.log(`EMPLOYEE_CREATED -> ${e.id} (${e.name})`);
            break;
          }
          case 'EMPLOYEE_UPDATED': {
            const { id, ...fields } = ev.update || {};
            const existing = employees.get(id);
            if (existing) {
              const updated = { ...existing, ...fields, updatedAt: ev.timestamp ?? Date.now() };
              employees.set(id, updated);
              console.log(`EMPLOYEE_UPDATED -> ${id} (${updated.name ?? 'unknown'})`);
            } else {
              // if update arrives before create (edge case), create a partial record
              const partial = { id, ...fields, createdAt: Date.now() };
              employees.set(id, partial);
              console.log(`EMPLOYEE_UPDATED (created partial) -> ${id}`);
            }
            break;
          }
          case 'EMPLOYEE_DELETED': {
            employees.delete(ev.id);
            console.log(`EMPLOYEE_DELETED -> ${ev.id}`);
            break;
          }
          default:
            console.warn('Unknown event action:', ev.action);
        }

        if (ev.eventId) processedEventIds.add(ev.eventId);
        // optionally prune processedEventIds set periodically to avoid memory growth
      } catch (err) {
        console.error('Error processing message', err);
      }
    }
  });
}

// start consumer in background
startConsumer().catch(err => {
  console.error('Consumer failed to start:', err);
  process.exit(1);
});

// Read endpoint: return current list
app.get('/employees', (req, res) => {
  const list = Array.from(employees.values()).sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0));
  res.json(list);
});

app.get('/health', (req, res) => res.json({ ok: true }));

app.listen(PORT, () => {
  console.log(`Read-service listening on ${PORT}`);
});
