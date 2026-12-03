
const express = require('express');
const { Kafka } = require('kafkajs');

const app = express();
app.use(express.json());

const kafka = new Kafka({
  clientId: 'load-test-gateway',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();
const consumer = kafka.consumer({
  groupId: 'k6-result-collector'
});

// Registro temporal de eventos procesados.
// Solo para esta simulación.
const completedEvents = new Map();

app.post('/events', async (req, res) => {
  try {
    const event = req.body;

    if (!event.id || !event.traceId) {
      return res.status(400).json({
        error: 'id y traceId son obligatorios'
      });
    }

    await producer.send({
      topic: 'topic-event-driven-1',
      messages: [{
        key: String(event.id),
        value: JSON.stringify(event)
      }]
    });

    res.status(202).json({
      accepted: true,
      eventId: event.id
    });

  } catch (error) {
    console.error('Error publicando evento:', error.message);

    res.status(500).json({
      accepted: false,
      error: 'No se pudo publicar el evento'
    });
  }
});

// Consultar si un evento terminó su procesamiento.
app.get('/events/:id', (req, res) => {
  const result = completedEvents.get(req.params.id);

  if (!result) {
    return res.status(404).json({
      status: 'PENDING'
    });
  }

  res.json(result);
});

async function start() {
  await producer.connect();
  await consumer.connect();

  await consumer.subscribe({
    topic: 'topic-event-final',
    fromBeginning: false
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());

      completedEvents.set(String(event.id), {
        status: 'PROCESSED',
        traceId: event.traceId,
        processedAt: new Date().toISOString()
      });
    }
  });

  app.listen(3001, () => {
    console.log('Load Test Gateway: http://localhost:3001');
  });
}

start().catch(console.error);
