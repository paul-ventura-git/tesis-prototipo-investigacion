const { Kafka, logLevel } = require('kafkajs');
const axios = require('axios');

// ================= CONFIG =================
const CONFIG = {
  CLIENT_ID: 'consumer-2-service',   // 🔁 CAMBIAR
  GROUP_ID: 'analytics-service',            // ⚠️ igual si quieres balanceo
  TOPIC: 'topic-event-driven-2',     // 🔁 CAMBIAR
  BROKERS: ['localhost:9092'],
  
  API_URL: 'http://localhost/api/kafka/',

  BATCH_SIZE: 10,
  FLUSH_INTERVAL_MS: 5000,

  MAX_RETRIES: 3,
  RETRY_DELAY_MS: 1000,

  DLQ_TOPIC: 'topic-dead-letter'     // 🔁 opcional
};

// ================= INIT =================
const kafka = new Kafka({
  clientId: CONFIG.CLIENT_ID,
  brokers: CONFIG.BROKERS,
  logLevel: logLevel.NOTHING
});

const consumer = kafka.consumer({ groupId: CONFIG.GROUP_ID });
const producer = kafka.producer(); // para DLQ

// ================= STATE =================
let buffer = [];
let flushing = false;

// ================= UTILS =================
const sleep = (ms) => new Promise(res => setTimeout(res, ms));

// Retry con backoff
async function sendWithRetry(batch) {
  for (let attempt = 1; attempt <= CONFIG.MAX_RETRIES; attempt++) {
    try {
      await axios.post(CONFIG.API_URL, batch, {
        headers: { 'Content-Type': 'application/json' }
      });

      console.log(`✅ Batch enviado (${batch.length})`);
      return true;

    } catch (err) {
      console.error(`❌ Error intento ${attempt}:`, err.message);

      if (attempt < CONFIG.MAX_RETRIES) {
        await sleep(CONFIG.RETRY_DELAY_MS * attempt);
      }
    }
  }

  return false;
}

// Enviar a DLQ
async function sendToDLQ(batch) {
  try {
    await producer.send({
      topic: CONFIG.DLQ_TOPIC,
      messages: batch.map(msg => ({
        value: JSON.stringify(msg)
      }))
    });

    console.warn(`⚠️ Enviado a DLQ (${batch.length})`);

  } catch (err) {
    console.error('🔥 Error enviando a DLQ:', err.message);
  }
}

// Flush seguro
async function flush() {
  if (flushing || buffer.length === 0) return;

  flushing = true;

  const batch = buffer;
  buffer = [];

  // Agregar atributo "consumer" a cada mensaje
  const enrichedBatch = batch.map(msg => ({
    ...msg,
    consumer: CONFIG.CLIENT_ID, // o "consumer-2"
    groupId: CONFIG.GROUP_ID // opcional, para trazabilidad
  }));

  const success = await sendWithRetry(enrichedBatch);

  if (!success) {
    await sendToDLQ(enrichedBatch);
  }

  flushing = false;
}

// ================= MAIN =================
async function start() {
  await consumer.connect();
  await producer.connect();

  console.log(`🚀 Consumer ${CONFIG.CLIENT_ID} conectado`);

  await consumer.subscribe({
    topic: CONFIG.TOPIC,
    fromBeginning: false
  });

  // Flush periódico
  setInterval(flush, CONFIG.FLUSH_INTERVAL_MS);

  await consumer.run({
    partitionsConsumedConcurrently: 1, // 🔒 clave

    eachBatchAutoResolve: false,

    eachBatch: async ({
      batch,
      resolveOffset,
      heartbeat,
      commitOffsetsIfNecessary
    }) => {

      for (const message of batch.messages) {
        try {
          const value = JSON.parse(message.value.toString());

          buffer.push(value);

          // Flush por tamaño
          if (buffer.length >= CONFIG.BATCH_SIZE) {
            await flush();
          }

          resolveOffset(message.offset);

          await heartbeat();

        } catch (err) {
          console.error('❌ Error procesando mensaje:', err.message);
        }
      }

      // Flush al final del batch
      await flush();

      await commitOffsetsIfNecessary();
    }
  });
}

start().catch(err => {
  console.error('🔥 Error fatal:', err);
  process.exit(1);
});