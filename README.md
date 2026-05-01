# mqtt-kafka-telegram

Bridge service: Subscribe ALL MQTT topics -> forward to Kafka, with Telegram alerts.

## Features
- Subscribe all MQTT topics (#)
- Auto-create Kafka topics
- Telegram alert on new topic discovery
- Reconnect handling with alert

## Stack
- Node.js
- [mqtt](https://www.npmjs.com/package/mqtt)
- [kafkajs](https://www.npmjs.com/package/kafkajs)

## Config
Edit constants in mqtt-kafka-bridge.js:
- MQTT_BROKER - MQTT broker URL
- KAFKA_BROKERS - Kafka broker list
- TG_TOKEN - Telegram bot token
- TG_CHAT - Telegram chat ID
