// collector/index.js
const express = require('express');
const bodyParser = require('body-parser');
const { Kafka } = require('kafkajs');
const cors = require('cors');

const PORT = 4000;
const app = express();
app.use(cors());
app.use(bodyParser.json());

// Connect to Kafka running locally
const kafka = new Kafka({
  clientId: 'collector-service',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer();

app.post('/track', async (req, res) => {
  try {
    const event = req.body;
    if (!event || !event.product_id) {
      return res.status(400).json({ error: 'Missing product_id' });
    }

    await producer.send({
      topic: 'user_events',
      messages: [
        { key: String(event.product_id), value: JSON.stringify(event) }
      ]
    });

    console.log('Event sent:', event);
    res.status(204).send(); // success with no body
  } catch (err) {
    console.error('Error producing message:', err);
    res.status(500).json({ error: 'Kafka error' });
  }
});

async function start() {
  await producer.connect();
  app.listen(PORT, () => console.log(`✅ Collector running on port ${PORT}`));
}

start().catch(err => {
  console.error('Failed to start collector', err);
  process.exit(1);
});
