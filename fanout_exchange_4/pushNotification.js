const amqp = require('amqplib');

const exchange = 'fanout_notification_exchange';

async function receiveNotifications() {
  const connection = await amqp.connect('amqp://localhost');
  const channel = await connection.createChannel();

  await channel.assertExchange(exchange, 'fanout', { durable: true });
  const { queue } = await channel.assertQueue('', {
    exclusive: true,
    autoDelete: true,
  });
  await channel.bindQueue(queue, exchange, '');

  console.log('Waiting for push notifications...');

  await channel.consume(queue, (message) => {
    if (message) {
      console.log('[Push Notification]', message.content.toString());
      channel.ack(message);
    }
  });
}

receiveNotifications().catch((error) => {
  console.error('Push notification consumer failed:', error);
  process.exitCode = 1;
});