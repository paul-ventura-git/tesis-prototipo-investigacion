
const { Kafka, logLevel } = require('kafkajs');
const axios = require('axios');

// ================= CONFIG =================
const CONFIG = {
  CLIENT_ID: 'data-ingestor-service',
  GROUP_ID: 'data-ingestor-group',

  INPUT_TOPIC: 'topic-event-final',
  DLQ_TOPIC: 'topic-dead-letter',

  BROKERS: ['localhost:9092'],

  API_URL: 'http://localhost/api/kafka/',

  BATCH_SIZE: 10,
  FLUSH_INTERVAL_MS: 5000,

  MAX_RETRIES: 3,
  RETRY_DELAY_MS: 1000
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

// Cada partición mantiene su propio offset pendiente.
const pendingOffsets = new Map();

// ================= UTILS =================
const sleep = (ms) =>
  new Promise(resolve => setTimeout(resolve, ms));

// ================= HTTP RETRY =================
async function sendWithRetry(batch) {

  for (
    let attempt = 1;
    attempt <= CONFIG.MAX_RETRIES;
    attempt++
  ) {

    try {

      await axios.post(CONFIG.API_URL, batch, {
        headers: {
          'Content-Type': 'application/json'
        },
        timeout: 10000
      });

      console.log(
        `✅ Batch enviado a API (${batch.length} eventos)`
      );

      return true;

    } catch (err) {

      console.error(
        `❌ Error HTTP intento ${attempt}:`,
        err.message
      );

      if (attempt < CONFIG.MAX_RETRIES) {

        await sleep(
          CONFIG.RETRY_DELAY_MS * attempt
        );

      }
    }
  }

  return false;
}

// ================= DEAD LETTER QUEUE =================
async function sendToDLQ(batch) {

  try {

    await producer.send({
      topic: CONFIG.DLQ_TOPIC,

      messages: batch.map(event => ({
        value: JSON.stringify({
          ...event,
          failedAt: new Date().toISOString(),
          failedService: CONFIG.CLIENT_ID,
          failureReason: 'API delivery failed'
        })
      }))
    });

    console.warn(
      `⚠️ Eventos enviados a DLQ (${batch.length})`
    );

    return true;

  } catch (err) {

    console.error(
      '🔥 Error enviando eventos a DLQ:',
      err.message
    );

    return false;
  }
}

// ================= COMMIT OFFSETS =================
async function commitPendingOffsets() {

  const offsets = [...pendingOffsets.values()];

  if (offsets.length === 0) return;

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

// ================= FLUSH =================
async function flush() {

  if (flushing || buffer.length === 0) return;

  flushing = true;

  const batch = buffer;
  buffer = [];

  try {

    // Enriquecer eventos
    const enrichedBatch = batch.map(event => ({
      ...event,
      ingestedAt: new Date().toISOString(),
      ingestor: CONFIG.CLIENT_ID
    }));

    // Enviar a API
    const success = await sendWithRetry(enrichedBatch);

    if (success) {

      console.log('📤 Ingestión completada');

    } else {

      // Si falla la API, enviar a DLQ
      const dlqSuccess = await sendToDLQ(enrichedBatch);

      if (!dlqSuccess) {

        // No confirmar offsets si tampoco se pudo enviar a DLQ.
        buffer = [...batch, ...buffer];

        return;
      }
    }

    // Confirmar únicamente después de la entrega
    await commitPendingOffsets();

  } catch (err) {

    console.error(
      '🔥 Error durante flush:',
      err.message
    );

    // Recuperar eventos para otro intento
    buffer = [...batch, ...buffer];

  } finally {

    flushing = false;
  }
}

// ================= MAIN =================
async function start() {

  await producer.connect();
  await consumer.connect();

  console.log('🚀 Data Ingestor conectado');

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
        buffer.push(event);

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

  // ================= GRACEFUL SHUTDOWN =================
  process.on('SIGINT', async () => {

    console.log('\n🛑 Cerrando Data Ingestor...');

    clearInterval(interval);

    await flush();

    await consumer.disconnect();
    await producer.disconnect();

    console.log('👋 Data Ingestor detenido');

    process.exit(0);
  });
}

// ================= START =================
start().catch(err => {

  console.error('🔥 Error fatal:', err);

  process.exit(1);
});
