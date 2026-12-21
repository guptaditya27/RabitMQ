// Payment Notification Service
const amqp = require('amqplib');

const receiveMessage = async () => {
  try {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    const exchange = 'notification_exchange';
    const queue = 'payment_queue';

    await channel.assertExchange(exchange, 'topic', { durable: true });
    await channel.assertQueue(queue, { durable: true });

    // Binds payment_queue to receive all payment.* routing keys from the producer
    await channel.bindQueue(queue, exchange, 'payment.*');

    console.log('Waiting for payment message...');

    channel.consume(
      queue,
      (msg) => {
        if (msg !== null) {
          console.log(
            `[Payment Notification] msg was consumed with routing key ${msg.fields.routingKey} and content ${msg.content.toString()}`
          );
          channel.ack(msg);
        }
      },
      { noAck: false }
    );
  } catch (error) {
    console.log('Error:', error);
  }
};

receiveMessage();
