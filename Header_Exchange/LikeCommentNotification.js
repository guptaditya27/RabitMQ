const amqp = require('amqplib');

const EXCHANGE = 'notification_exchange';

async function receiveLikeAndCommentNotifications() {
  const connection = await amqp.connect('amqp://localhost');

  try {
    const channel = await connection.createChannel();
    await channel.assertExchange(EXCHANGE, 'headers', { durable: true });

    const { queue } = await channel.assertQueue('', {
      exclusive: true,
      autoDelete: true,
    });

    // Each binding represents one alternative; both deliver to this same queue.
    await channel.bindQueue(queue, EXCHANGE, '', {
      'x-match': 'any',
      notificationType: 'comment',
    });
    await channel.bindQueue(queue, EXCHANGE, '', {
      'x-match': 'any',
      notificationType: 'like',
    });

    console.log('Waiting for like and comment notifications...');
    await channel.consume(
      queue,
      (message) => {
        if (message) {
          const type = message.properties.headers.notificationType;
          console.log(
            `[${type}] ${message.content.toString()} | headers: ${JSON.stringify(message.properties.headers)}`,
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

receiveLikeAndCommentNotifications().catch((error) => {
  console.error('Like/comment consumer failed:', error);
  process.exitCode = 1;
});