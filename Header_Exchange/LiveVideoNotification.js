const amqp = require('amqplib');

const EXCHANGE = 'notification_exchange';

async function receiveLiveStreamNotifications() {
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
      notificationType: 'live_stream',
      contentType: 'gaming',
    });

    console.log('Waiting for gaming live-stream notifications...');
    await channel.consume(
      queue,
      (message) => {
        if (message) {
          console.log(
            `[Live stream] ${message.content.toString()} | headers: ${JSON.stringify(message.properties.headers)}`,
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

receiveLiveStreamNotifications().catch((error) => {
  console.error('Live stream consumer failed:', error);
  process.exitCode = 1;
});