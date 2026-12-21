const amqp = require('amqplib');

const EXCHANGE = 'notification_exchange';

async function publishNotifications() {
  const connection = await amqp.connect('amqp://localhost');

  try {
    const channel = await connection.createChannel();
    await channel.assertExchange(EXCHANGE, 'headers', { durable: true });

    async function sendNotifications(headers, message) {
      const body = JSON.stringify(message);
      channel.publish(EXCHANGE, '', Buffer.from(body), {
        persistent: true,
        headers,
      });

      console.log(`[x] Sent ${JSON.stringify(headers)}: ${body}`);
    }

    await sendNotifications(
      { notificationType: 'new_video', contentType: 'video' },
      { videoId: 'video-101', title: 'New upload: RabbitMQ Headers' },
    );
    await sendNotifications(
      { notificationType: 'live_stream', contentType: 'gaming' },
      { streamId: 'stream-202', title: 'Gaming live now' },
    );
    await sendNotifications(
      { notificationType: 'comment', contentType: 'video' },
      { videoId: 'video-101', comment: 'Great explanation!' },
    );
    await sendNotifications(
      { notificationType: 'like', contentType: 'video' },
      { videoId: 'video-101', user: 'viewer-7' },
    );
    await sendNotifications(
      { notificationType: 'channel_update', contentType: 'channel' },
      { channelId: 'channel-303', title: 'Channel update' },
    );

    await channel.close();
  } finally {
    await connection.close();
  }
}

publishNotifications().catch((error) => {
  console.error('Failed to publish notifications:', error);
  process.exitCode = 1;
});
