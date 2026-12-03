
const { Kafka, logLevel } = require('kafkajs');

// ================= CONFIG =================
const CONFIG = {
  CLIENT_ID: 'event-dispatcher-service',
  GROUP_ID: 'event-dispatcher-group',

  INPUT_TOPIC: 'topic-event-aggregated',

  BROKERS: ['localhost:9092'],

  ROUTES: {
    payment: 'topic-payments',
    order: 'topic-orders',
    default: 'topic-event-processed'
  }
};

// ================= INIT =================
const kafka = new Kafka({
  clientId: CONFIG.CLIENT_ID,
  brokers: CONFIG.BROKERS,
  logLevel: logLevel.NOTHING
});

const consumer = kafka.consumer({
  groupId: CONFIG.GROUP_ID
});

const producer = kafka.producer();

// ================= DISPATCH =================
async function dispatchEvents(events) {

  const groupedEvents = {};

  for (const event of events) {

    const destination =
      CONFIG.ROUTES[event.type] ||
      CONFIG.ROUTES.default;

    if (!groupedEvents[destination]) {
      groupedEvents[destination] = [];
    }

    groupedEvents[destination].push(event);
  }

  // Publicar eventos agrupados por destino
  for (const [topic, messages] of Object.entries(groupedEvents)) {

    await producer.send({
      topic,
      messages: messages.map(event => ({
        value: JSON.stringify({
          ...event,
          dispatchedAt: new Date().toISOString(),
          destinationTopic: topic
        })
      }))
    });

    console.log(
      `📤 ${messages.length} eventos enviados a ${topic}`
    );
  }
}

// ================= MAIN =================
async function start() {

  await consumer.connect();
  await producer.connect();

  console.log('🚀 Event Dispatcher conectado');

  await consumer.subscribe({
    topic: CONFIG.INPUT_TOPIC,
    fromBeginning: false
  });

  await consumer.run({

    eachMessage: async ({ message }) => {

      try {

        const batch = JSON.parse(
          message.value.toString()
        );

        console.log(
          `📥 Batch recibido: ${batch.totalEvents} eventos`
        );

        await dispatchEvents(batch.events);

      } catch (err) {
        console.error(
          '❌ Error despachando eventos:',
          err.message
        );
      }
    }
  });
}

start().catch(err => {
  console.error('🔥 Error fatal:', err);
  process.exit(1);
});
