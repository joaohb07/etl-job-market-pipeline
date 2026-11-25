import express from 'express';
import amqp from 'amqplib';

const app = express();
const PORT = process.env.PORT || 4000;
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://guest:guest@rabbitmq:5672';

app.use(express.json());

let brokerConnected = false;

async function connectBrokerWithRetry(retries = 10, delayMs = 3000) {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      brokerConnected = true;
      console.log(`[notification-service] Connected to RabbitMQ at ${RABBITMQ_URL}`);
      conn.on('close', () => {
        brokerConnected = false;
        console.warn('[notification-service] RabbitMQ connection closed.');
      });
      return conn;
    } catch (err) {
      console.warn(`[notification-service] RabbitMQ not ready (attempt ${attempt}/${retries}): ${err.message}`);
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }
  throw new Error('Could not connect to RabbitMQ after retries');
}

app.get('/health', (_req, res) => {
  res.status(brokerConnected ? 200 : 503).json({
    service: 'notification-service',
    status: brokerConnected ? 'healthy' : 'degraded',
    brokerConnected,
    timestamp: new Date().toISOString(),
  });
});

app.listen(PORT, async () => {
  console.log(`[notification-service] HTTP API listening on port ${PORT}`);
  try {
    await connectBrokerWithRetry();
  } catch (err) {
    console.error('[notification-service] Fatal broker error:', err.message);
  }
});
