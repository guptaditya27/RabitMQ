const amqp = require('amqplib');

async function recivemail() {
  try {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    await channel.assertQueue('subscribed_mail_queue', { durable: true });
    channel.consume('subscribed_mail_queue', (message) => {
      if (message != null) {
        console.log('REcived Message For Subscribed User:- \n', JSON.parse(message.content));
        channel.ack(message);
      }
    });
  } catch (error) {
    console.log(error);
  }
}
recivemail();
