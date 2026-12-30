const { Kafka, Partitioners } = require("kafkajs");

const kafka = new Kafka({
  clientId: "payment-rapdrp-producer",
  brokers: [process.env.KAFKA_BROKER],
  ssl: false,
  sasl: undefined
});

const producer = kafka.producer({
  allowAutoTopicCreation: false,
  createPartitioner: Partitioners.LegacyPartitioner
});

async function connectProducer() {
  await producer.connect();
  console.log("Kafka Producer connected");
}

async function sendToKafka(topic, event) {
  try {
    await producer.send({
      topic,
      messages: [
        {
          // key: event.id, // key-based partitioning preserved
          value: JSON.stringify(event),
          headers: {
            "Content-Type": "application/json"
          }
        }
      ]
    });
    return true;
  } catch (e) {
    console.log("Error in publishing to KAFKA"+e.messages);
    return false;
  }
  
}

module.exports = { connectProducer, sendToKafka };
