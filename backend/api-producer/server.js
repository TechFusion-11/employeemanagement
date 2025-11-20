// backend/api-producer/server.js
import express from 'express';
import cors from 'cors';
import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';

const app = express();
app.use(cors());
app.use(express.json());

const KAFKA_BROKERS = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092'];
const TOPIC = process.env.KAFKA_TOPIC || 'employees';
const PORT = process.env.PORT ? Number(process.env.PORT) : 4000;

const kafka = new Kafka({
  clientId: 'employee-producer',
  brokers: KAFKA_BROKERS
});

const producer = kafka.producer();

try {
  // top-level await is supported in modern Node ESM; try/catch to show connection issues
  await producer.connect();
  console.log('Kafka producer connected to', KAFKA_BROKERS.join(','));
} catch (err) {
  console.error('Failed to connect producer to Kafka:', err);
  // don't exit; keep server up so errors are visible. In production you might exit.
}

// helper: send event to Kafka
async function produceEvent(event) {
  try {
    await producer.send({
      topic: TOPIC,
      messages: [{ value: JSON.stringify(event) }]
    });
  } catch (err) {
    console.error('Failed to produce event', event, err);
    throw err;
  }
}

/**
 * POST /employees
 * body: { name, title, department, email }
 */
app.post('/employees', async (req, res) => {
  const { name, title, department, email } = req.body;
  if (!name || !email) return res.status(400).json({ error: 'name and email required' });

  const employee = {
    id: uuidv4(),
    name,
    title: title ?? '',
    department: department ?? '',
    email,
    createdAt: Date.now()
  };

  const event = {
    action: 'EMPLOYEE_CREATED',
    employee,
    eventId: uuidv4(),
    timestamp: Date.now()
  };

  try {
    await produceEvent(event);
    // 202 Accepted — event has been accepted for processing
    return res.status(202).json({ status: 'accepted', event });
  } catch (err) {
    return res.status(500).json({ error: 'failed to produce event' });
  }
});

/**
 * PUT /employees/:id
 * body: partial fields to update (e.g., { name, title })
 */
app.put('/employees/:id', async (req, res) => {
  const id = req.params.id;
  const update = req.body || {};

  const event = {
    action: 'EMPLOYEE_UPDATED',
    update: { id, ...update },
    eventId: uuidv4(),
    timestamp: Date.now()
  };

  try {
    await produceEvent(event);
    return res.status(202).json({ status: 'accepted', event });
  } catch (err) {
    return res.status(500).json({ error: 'failed to produce event' });
  }
});

/**
 * DELETE /employees/:id
 */
app.delete('/employees/:id', async (req, res) => {
  const id = req.params.id;
  const event = {
    action: 'EMPLOYEE_DELETED',
    id,
    eventId: uuidv4(),
    timestamp: Date.now()
  };

  try {
    await produceEvent(event);
    return res.status(202).json({ status: 'accepted', event });
  } catch (err) {
    return res.status(500).json({ error: 'failed to produce event' });
  }
});

app.get('/health', (req, res) => res.json({ ok: true, kafka: producer ? true : false }));

app.listen(PORT, () => {
  console.log(`Producer API listening on ${PORT} (topic: ${TOPIC})`);
});
