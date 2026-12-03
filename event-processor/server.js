
const { Kafka, logLevel } = require('kafkajs');

// ================= CONFIG =================
const CONFIG = {
  CLIENT_ID: 'event-processor-service',
  GROUP_ID: 'event-processor-group',

  INPUT_TOPIC: 'topic-event-processed',
  OUTPUT_TOPIC: 'topic-event-final',

  BROKERS: ['localhost:9092']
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

// ================= PROCESS =================
function processEvent(event) {

  return {
    ...event,

    // Metadatos de procesamiento
    processing: {
      status: 'PROCESSED',
      processor: CONFIG.CLIENT_ID,
      processedAt: new Date().toISOString()
    },

    // Normalización
    value: String(event.value ?? ''),

    // Identificador de trazabilidad
    traceId: event.traceId || `trace-${event.id}`
  };
}

// ================= MAIN =================
async function start() {

  await consumer.connect();
  await producer.connect();

  console.log('🚀 Event Processor conectado');

  await consumer.subscribe({
    topic: CONFIG.INPUT_TOPIC,
    fromBeginning: false
  });

  await consumer.run({

    eachMessage: async ({ message }) => {

      try {

        const event = JSON.parse(
          message.value.toString()
        );

        const processedEvent = processEvent(event);

        await producer.send({
          topic: CONFIG.OUTPUT_TOPIC,
          messages: [{
            value: JSON.stringify(processedEvent)
          }]
        });

        console.log(
          `✅ Evento procesado: ${processedEvent.id}`
        );

      } catch (err) {
        console.error(
          '❌ Error procesando evento:',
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
