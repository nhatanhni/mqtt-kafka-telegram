// mqtt-kafka-bridge.js
// Subscribe ALL MQTT topics (#) → Kafka, auto-create topic, Telegram alert on new topic
const mqtt = require('mqtt');
const { Kafka } = require('kafkajs');
const http = require('http');
const https = require('https');

const MQTT_BROKER = 'mqtts://127.0.0.1:8004';
const MQTT_USER = 'superadmin';
const MQTT_PASS = 'Geoaiot!@#';
const KAFKA_BROKER = 'localhost:9092';

const TG_TOKEN = '8013376646:AAFzx0n974D72f52_rD1EO1-v8tK2FAzUng';
const TG_CHAT  = '1294363984';

// Map MQTT topic prefix → Kafka topic (tinh san)
const PREFIX_MAP = [
  { prefix: 'RL/DATA/',  kafka: 'rl.data'      },
  { prefix: 'station/',  kafka: 'station.data'  },
];

function mqttToKafkaTopic(mqttTopic) {
  for (const { prefix, kafka } of PREFIX_MAP) {
    if (mqttTopic.startsWith(prefix)) return kafka;
  }
  // Topic la: tach / thanh . va lowercase
  return 'iot.' + mqttTopic.replace(/\//g, '.').replace(/[^a-zA-Z0-9._-]/g, '_').toLowerCase();
}

const kafka = new Kafka({ clientId: 'mqtt-bridge', brokers: [KAFKA_BROKER] });
const producer = kafka.producer();
let kafkaAdmin;

const knownTopics   = new Set();  // Kafka topics da tao
const seenMqtt      = new Map();  // mqttTopic -> { count, firstSeen, lastSeen }
const alertedTopics = new Set();  // da gui Telegram

function sendTelegram(text) {
  const body = JSON.stringify({ chat_id: TG_CHAT, text, parse_mode: 'HTML' });
  const req = https.request({
    hostname: 'api.telegram.org',
    path: `/bot${TG_TOKEN}/sendMessage`,
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body) },
  });
  req.on('error', () => {});
  req.write(body);
  req.end();
}

async function ensureKafkaTopic(kafkaTopic) {
  if (knownTopics.has(kafkaTopic)) return;
  knownTopics.add(kafkaTopic);
  try {
    const existing = await kafkaAdmin.listTopics();
    if (!existing.includes(kafkaTopic)) {
      await kafkaAdmin.createTopics({ topics: [{ topic: kafkaTopic, numPartitions: 1 }] });
      console.log('[Kafka] Auto-created topic:', kafkaTopic);
    }
  } catch (e) {
    console.error('[Kafka] Create topic error:', e.message);
  }
}

async function start() {
  await producer.connect();

  kafkaAdmin = kafka.admin();
  await kafkaAdmin.connect();

  // Tao cac topic co san
  const presets = [...new Set(PREFIX_MAP.map(p => p.kafka))];
  const existing = await kafkaAdmin.listTopics();
  const toCreate = presets.filter(t => !existing.includes(t)).map(t => ({ topic: t, numPartitions: 1 }));
  if (toCreate.length) {
    await kafkaAdmin.createTopics({ topics: toCreate });
  }
  presets.forEach(t => knownTopics.add(t));
  console.log('[Kafka] Ready. Topics:', presets.join(', '));

  const client = mqtt.connect(MQTT_BROKER, {
    username: MQTT_USER, password: MQTT_PASS,
    rejectUnauthorized: false,
    clientId: 'mqtt_bridge_' + Math.random().toString(16).slice(2, 8),
  });

  client.on('connect', () => {
    console.log('[MQTT] Connected → subscribing #');
    client.subscribe('#', { qos: 1 });
    sendTelegram('🔗 <b>MQTT-Kafka Bridge</b> connected\nListening all topics...');
  });

  client.on('message', async (topic, payload) => {
    const ts = new Date().toISOString();
    const kafkaTopic = mqttToKafkaTopic(topic);
    const isNew = !seenMqtt.has(topic);

    // Cap nhat stats
    if (isNew) {
      seenMqtt.set(topic, { count: 1, firstSeen: ts, lastSeen: ts });
    } else {
      const s = seenMqtt.get(topic);
      s.count++;
      s.lastSeen = ts;
    }

    console.log(`[MQTT] ${ts.slice(11,19)} | ${topic} | len=${payload.length} → ${kafkaTopic}${isNew ? ' [NEW]' : ''}`);

    // Tao Kafka topic neu can
    await ensureKafkaTopic(kafkaTopic);

    // Gui Telegram neu topic moi chua alert
    if (isNew && !alertedTopics.has(topic)) {
      alertedTopics.add(topic);
      const preview = payload.length <= 20
        ? payload.toString('hex')
        : payload.slice(0, 20).toString('hex') + '...';
      sendTelegram(
        `🆕 <b>MQTT Topic mới phát hiện!</b>\n` +
        `📡 Topic: <code>${topic}</code>\n` +
        `📦 Payload: ${payload.length} bytes\n` +
        `🗄 Kafka: <code>${kafkaTopic}</code>\n` +
        `🔍 Hex: <code>${preview}</code>\n` +
        `⏰ ${ts.slice(0,19).replace('T',' ')}`
      );
    }

    // Push to Kafka
    try {
      await producer.send({
        topic: kafkaTopic,
        messages: [{
          key: topic,
          value: JSON.stringify({
            topic, timestamp: ts,
            payload_hex: payload.toString('hex'),
            payload_len: payload.length,
            payload_json: (() => { try { return JSON.parse(payload.toString('utf8')); } catch { return null; } })(),
          }),
        }],
      });
    } catch (e) {
      console.error('[Kafka] Send error:', e.message);
    }
  });

  client.on('error', e => console.error('[MQTT] Error:', e.message));
  client.on('offline', () => {
    console.log('[MQTT] Offline - reconnecting...');
    sendTelegram('⚠️ MQTT Bridge mất kết nối, đang reconnect...');
  });

  // Stats moi 10 phut
  setInterval(() => {
    if (seenMqtt.size === 0) return;
    let report = '📊 <b>MQTT Stats (10 phút)</b>\n';
    for (const [t, s] of seenMqtt.entries()) {
      report += `• <code>${t}</code>: ${s.count} msgs\n`;
    }
    console.log('[STATS]', JSON.stringify(Object.fromEntries(seenMqtt)));
    // Reset count
    for (const s of seenMqtt.values()) s.count = 0;
  }, 10 * 60 * 1000);

  // Keepalive HTTP + stats API
  http.createServer((req, res) => {
    const data = {
      status: 'ok',
      uptime: Math.round(process.uptime()),
      mqtt_topics: Object.fromEntries(seenMqtt),
      kafka_topics: [...knownTopics],
    };
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(data, null, 2));
  }).listen(18086, '127.0.0.1');
  console.log('[HTTP] Stats: http://127.0.0.1:18086');
}

process.on('uncaughtException', e => console.error('[FATAL]', e.message));
process.on('unhandledRejection', e => console.error('[REJECT]', e));
start().catch(e => { console.error(e); process.exit(1); });
