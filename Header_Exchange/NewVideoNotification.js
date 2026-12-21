const amqp = require('amqplib');

const EXCHANGE = 'notification_exchange';

async function receiveNewVideoNotifications() {
  const connection = await amqp.connect('amqp://localhost');

  try {
    const channel = await connection.createChannel();
    await channel.assertExchange(EXCHANGE, 'headers', { durable: true });

    const { queue } = await channel.assertQueue('', {
      exclusive: true,
      autoDelete: true,
    });

    await channel.bindQueue(queue, EXCHANGE, '', {
      'x-match': 'all',
      notificationType: 'new_video',
      contentType: 'video',
    });

    console.log('Waiting for new video notifications...');
    await channel.consume(
      queue,
      (message) => {
        if (message) {
          console.log(
            `[New video] ${message.content.toString()} | headers: ${JSON.stringify(message.properties.headers)}`,
          );
          channel.ack(message);
        }
      },
      { noAck: false },
    );
  } catch (error) {
    await connection.close();
    throw error;
  }
}

receiveNewVideoNotifications().catch((error) => {
  console.error('New video consumer failed:', error);
  process.exitCode = 1;
});