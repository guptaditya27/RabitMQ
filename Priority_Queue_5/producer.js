// amqplib library ko load karte hain, isi se Node.js RabbitMQ se baat karega.
const amqp = require('amqplib');

// Queue ka ek hi naam producer aur consumer dono mein use hona chahiye.
const QUEUE = 'priority_queue';

// Ye sample messages hain; priority number jitna bada, message utna important.
const messages = [
  // Priority 1: kam important kaam.
  { task: 'Low-priority task', priority: 1 },
  // Priority 5: normal importance ka kaam.
  { task: 'Normal-priority task', priority: 5 },
  // Priority 10: is example mein sabse zyada important kaam.
  { task: 'Urgent task', priority: 10 },
  // Ek aur low-priority message, ordering dekhne ke liye.
  { task: 'Another low-priority task', priority: 2 },
];

// Ye async function RabbitMQ se connect karke messages bhejta hai.
async function publishMessages() {
  // Local RabbitMQ server se connection kholte hain.
  const connection = await amqp.connect('amqp://localhost');
  // Channel RabbitMQ par queue aur messages ke saath kaam karne ka raasta hai.
  let channel;

  try {
    // Confirm channel batata hai ki RabbitMQ ne messages receive kiye ya nahi.
    channel = await connection.createConfirmChannel();
    // Durable queue server restart hone par bhi queue ko rehne deti hai.
    await channel.assertQueue(QUEUE, {
      durable: true,
      // Queue ko priority feature dete hain; maximum allowed priority 10 hai.
      arguments: { 'x-max-priority': 10 },
    });

    // List ke har message ko ek-ek karke queue mein bhejte hain.
    for (const message of messages) {
      // Object ko JSON text, phir bytes mein badal kar queue ko bhejte hain.
      channel.sendToQueue(QUEUE, Buffer.from(JSON.stringify(message)), {
        // Persistent message broker restart ke baad bhi bach sakta hai.
        persistent: true,
        // Is message ki priority RabbitMQ ko batati hai.
        priority: message.priority,
      });
      // Console mein batate hain ki kaunsa message aur priority bheji gayi.
      console.log(`Queued "${message.task}" (priority ${message.priority})`);
    }

    // Aage tabhi badhte hain jab broker bheje gaye messages confirm kar de.
    await channel.waitForConfirms();
  } finally {
    // Channel bana tha to use band karte hain, taaki resource khula na rahe.
    if (channel) {
      await channel.close();
    }
    // Kaam khatam hone par RabbitMQ connection band karte hain.
    await connection.close();
  }
}

// Function chalate hain; error aaye to use dikhate hain aur failure code set karte hain.
publishMessages().catch((error) => {
  // Error ko chupane ke bajay terminal mein print karte hain.
  console.error('Failed to publish messages:', error);
  // Process ko batate hain ki run failure ke saath khatam hua.
  process.exitCode = 1;
});