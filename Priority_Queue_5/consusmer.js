// amqplib library RabbitMQ ke saath connection aur messages manage karti hai.
const amqp = require('amqplib');

// Producer wali same queue ka naam yahan bhi use karna zaroori hai.
const QUEUE = 'priority_queue';

// Ye async function RabbitMQ se messages receive karta rahega.
async function consumeMessages() {
  // Local RabbitMQ server se connection banate hain.
  const connection = await amqp.connect('amqp://localhost');
  // Channel queue declare karne, messages lene aur ack bhejne ke kaam aata hai.
  const channel = await connection.createChannel();

  // Wahi durable priority queue ensure karte hain jo producer ne declare ki thi.
  await channel.assertQueue(QUEUE, {
    durable: true,
    // Dono taraf queue settings same rakhein; maximum priority 10 hai.
    arguments: { 'x-max-priority': 10 },
  });
  // Ek baar mein ek hi unacknowledged message lene se priority ordering behtar rehti hai.
  await channel.prefetch(1);

  // Batate hain ki consumer queue par messages ka wait kar raha hai.
  console.log(`Waiting for messages in "${QUEUE}"...`);

  // Queue par listener lagate hain; naya message aate hi callback chalta hai.
  await channel.consume(QUEUE, (message) => {
    // null ka matlab consumer cancel hua; is case mein process karne ko message nahi hai.
    if (message === null) {
      return;
    }

    // Message bytes ko text aur phir JSON object mein badalte hain.
    const body = JSON.parse(message.content.toString());
    // Message ka task aur RabbitMQ se mili priority terminal mein dikhate hain.
    console.log(
      `Received "${body.task}" (priority ${message.properties.priority})`,
    );
    // Ack RabbitMQ ko batata hai ki message successfully process ho gaya.
    channel.ack(message);
  });
}

// Consumer start karte hain; error aaye to terminal mein dikhate hain.
consumeMessages().catch((error) => {
  // Connection ya setup ki problem ko print karte hain.
  console.error('Failed to consume messages:', error);
  // Process ko failure status ke saath exit hone dene ke liye code set karte hain.
  process.exitCode = 1;
});