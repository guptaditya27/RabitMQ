// Order Notification Service
const amqp = require('amqplib');

const receiveMessage = async () => {
  try {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    const exchange = 'notification_exchange';
    const queue = 'order_queue';

    await channel.assertExchange(exchange, 'topic', { durable: true });
    await channel.assertQueue(queue, { durable: true });

    // Note: In a topic exchange, you also need to bind the queue to the exchange
    await channel.bindQueue(queue, exchange, 'order.*');

    console.log('Waiting for message');

    channel.consume(
      queue,
      (msg) => {
        if (msg !== null) {
          console.log(
            `[Order Notification] msg was consumed with routing key ${msg.fields.routingKey} and content ${msg.content.toString()}`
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
