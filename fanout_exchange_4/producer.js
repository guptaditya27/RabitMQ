const amqp = require('amqplib');

const exchange = 'fanout_notification_exchange';

async function sendNotification() {
  let connection;

  try {
    connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    await channel.assertExchange(exchange, 'fanout', { durable: true });

    const notification = {
      message: 'A new notification is available',
      createdAt: new Date().toISOString(),
    };

    channel.publish(
      exchange,
      '',
      Buffer.from(JSON.stringify(notification)),
      { persistent: true }
    );

    console.log('Sent notification:', notification);
    await channel.close();
  } catch (error) {
    console.error('Failed to send notification:', error);
    process.exitCode = 1;
  } finally {
    if (connection) {
      await connection.close();
    }
  }
}

sendNotification();