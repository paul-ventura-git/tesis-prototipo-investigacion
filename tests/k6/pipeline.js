
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend, Rate, Counter } from 'k6/metrics';

// Indicadores personalizados
const pipelineLatency = new Trend('pipeline_e2e_ms', true);
const publishLatency = new Trend('pipeline_publish_ms', true);
const pipelineSuccess = new Rate('pipeline_success');

const eventsSubmitted = new Counter('events_submitted');
const eventsCompleted = new Counter('events_completed');
const eventsFailed = new Counter('events_failed');
const pollRequests = new Counter('event_poll_requests');

const BASE_URL = 'http://localhost:3001';

const POLL_INTERVAL = 0.05; // 50 ms
const MAX_ATTEMPTS = 200;   // Máximo 10 segundos

// Códigos HTTP esperados para cada operación
const publishResponse = http.expectedStatuses(202);
const pollResponse = http.expectedStatuses(200, 404);

export const options = {
  scenarios: {
    pipeline_load: {
      executor: 'constant-vus',
      vus: 100,
      duration: '1m',
      gracefulStop: '30s'
    }
  },

  thresholds: {
    pipeline_e2e_ms: [
      'p(95)<5000',
      'p(99)<10000'
    ],
    pipeline_publish_ms: [
      'p(95)<1000'
    ],
    pipeline_success: [
      'rate>0.95'
    ]
  }
};

export default function () {

  const id = `${__VU}-${__ITER}-${Date.now()}`;

  const event = {
    id,
    traceId: `trace-${id}`,
    type: 'test',
    value: `test-${id}`,
    producer: 'k6-load-test',
    timestamp: new Date().toISOString()
  };

  const start = Date.now();

  // 1. Publicación del evento
  const response = http.post(
    `${BASE_URL}/events`,
    JSON.stringify(event),
    {
      headers: {
        'Content-Type': 'application/json'
      },
      responseCallback: publishResponse,
      tags: { name: 'event_publish' }
    }
  );

  publishLatency.add(response.timings.duration);

  const accepted = check(response, {
    'Evento aceptado por Kafka': (r) => r.status === 202
  });

  if (!accepted) {
    pipelineSuccess.add(false);
    eventsFailed.add(1);
    return;
  }

  eventsSubmitted.add(1);

  // 2. Verificación del procesamiento
  let completed = false;

  for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {

    const result = http.get(
      `${BASE_URL}/events/${id}`,
      {
        responseCallback: pollResponse,
        tags: { name: 'event_status_poll' }
      }
    );

    pollRequests.add(1);

    if (result.status === 200) {

      const status = result.json('status');

      if (status === 'PROCESSED') {
        completed = true;
        break;
      }
    }

    if (attempt < MAX_ATTEMPTS - 1) {
      sleep(POLL_INTERVAL);
    }
  }

  // 3. Registro de resultados
  pipelineSuccess.add(completed);

  if (completed) {

    const elapsed = Date.now() - start;

    pipelineLatency.add(elapsed);
    eventsCompleted.add(1);

  } else {
    eventsFailed.add(1);
  }
}
