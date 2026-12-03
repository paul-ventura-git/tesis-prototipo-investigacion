const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'producer-2-service',
  brokers: ['localhost:9092'] // ajusta si usas otro puerto
});

const producer = kafka.producer();

const TOPIC = 'topic-event-driven-2';

// Generador simple de mensajes random
function generateMessage() {
  return {
    id: Math.floor(Math.random() * 10000),
    value: Math.random().toString(36).substring(2, 8),
    timestamp: new Date().toISOString(),
    producer: 'producer-2',
    topic: TOPIC
  };
}

async function start() {
  await producer.connect();
  console.log('Producer-2 conectado');

  setInterval(async () => {
    const message = generateMessage();

    await producer.send({
      topic: TOPIC,
      messages: [
        { value: JSON.stringify(message) }
      ]
    });

    console.log('Mensaje enviado:', message);
  }, 2000);
}

start().catch(console.error);