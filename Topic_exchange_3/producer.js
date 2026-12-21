// Topic Producer JS
const amqp = require('amqplib');

const sendMessage = async (routingKey, message) => {
  try {
    const connection = await amqp.connect("amqp://localhost");
    const channel = await connection.createChannel();

    const exchange = "notification_exchange";
    const exchangeType = "topic";

    // In topic exchange, the producer does not create a queue or bind it; the consumer handles that.
    await channel.assertExchange(exchange, exchangeType, { durable: true });

    channel.publish(
      exchange,
      routingKey,
      Buffer.from(JSON.stringify(message))
    );

    console.log(" [x] Sent '%s': '%s'", routingKey, JSON.stringify(message));
    console.log(`msg was sent with routing key as ${routingKey} and content as ${JSON.stringify(message)}`);

    setTimeout(() => {
      connection.close();
    }, 500);
  } catch (error) {
    console.log(error);
  }
};

// Example calls from the bottom-right box:
sendMessage("order.placed", { orderId: 12347, status: "placed" });
sendMessage("payment.processed", { paymentId: 678990, status: "processed" });