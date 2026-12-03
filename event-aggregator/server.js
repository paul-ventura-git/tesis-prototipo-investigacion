
const { Kafka, logLevel } = require('kafkajs');

// ================= CONFIG =================
const CONFIG = {
  CLIENT_ID: 'event-aggregator-service',
  GROUP_ID: 'event-aggregator-group',

  INPUT_TOPIC: 'topic-event-driven-1',
  OUTPUT_TOPIC: 'topic-event-aggregated',

  BROKERS: ['localhost:9092'],

  BATCH_SIZE: 10,
  FLUSH_INTERVAL_MS: 5000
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

// ================= STATE =================
let buffer = [];
let flushing = false;

const pendingOffsets = new Map();

// ================= FLUSH =================
async function flush() {

  if (flushing || buffer.length === 0) return;

  flushing = true;

  const batch = buffer;
  buffer = [];

  try {

    // Publicar batch en Kafka
    await producer.send({
      topic: CONFIG.OUTPUT_TOPIC,
      messages: [{
        value: JSON.stringify({
          batchId: `batch-${Date.now()}`,
          totalEvents: batch.length,
          timestamp: new Date().toISOString(),
          events: batch
        })
      }]
    });

    console.log(
      `📦 Batch publicado: ${batch.length} eventos`
    );

    // Confirmar offsets después de publicar
    const offsets = [...pendingOffsets.values()];

    if (offsets.length > 0) {

      await consumer.commitOffsets(
        offsets.map(item => ({
          topic: item.topic,
          partition: item.partition,
          offset: (BigInt(item.offset) + 1n).toString()
        }))
      );

      pendingOffsets.clear();

      console.log(
        `✅ Offsets confirmados: ${offsets.length}`
      );
    }

  } catch (err) {

    console.error(
      '❌ Error publicando batch o confirmando offsets:',
      err.message
    );

    // Recuperar eventos para un nuevo intento
    buffer = [...batch, ...buffer];

  } finally {

    flushing = false;
  }
}

// ================= MAIN =================
async function start() {

  await producer.connect();
  await consumer.connect();

  console.log('🚀 Event Aggregator conectado');

  await consumer.subscribe({
    topic: CONFIG.INPUT_TOPIC,
    fromBeginning: false
  });

  // Flush periódico
  const interval = setInterval(
    flush,
    CONFIG.FLUSH_INTERVAL_MS
  );

  await consumer.run({

    autoCommit: false,

    eachMessage: async ({
      topic,
      partition,
      message
    }) => {

      try {

        const event = JSON.parse(
          message.value.toString()
        );

        // Agregar evento al buffer
        buffer.push({
          ...event,
          sourceTopic: topic,
          sourcePartition: partition,
          sourceOffset: message.offset
        });

        // Registrar offset pendiente
        const key = `${topic}-${partition}`;

        pendingOffsets.set(key, {
          topic,
          partition,
          offset: message.offset
        });

        console.log(
          `📥 Evento recibido. Buffer: ${buffer.length}`
        );

        // Flush por tamaño
        if (buffer.length >= CONFIG.BATCH_SIZE) {
          await flush();
        }

      } catch (err) {

        console.error(
          '❌ Error procesando mensaje:',
          err.message
        );

        throw err;
      }
    }
  });

  // Cierre controlado
  process.on('SIGINT', async () => {

    console.log('\n🛑 Cerrando Event Aggregator...');

    clearInterval(interval);

    await flush();

    await consumer.disconnect();
    await producer.disconnect();

    console.log('👋 Event Aggregator detenido');

    process.exit(0);
  });
}

// ================= START =================
start().catch(err => {

  console.error('🔥 Error fatal:', err);

  process.exit(1);
});
