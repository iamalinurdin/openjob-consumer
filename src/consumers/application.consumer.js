import "dotenv/config";
import amqp from "amqplib";

const QUEUE_NAME = "application:apply";

const init = async () => {
  const connection = await amqp.connect({
    hostname: process.env.RABBITMQ_HOST,
    port: Number(process.env.RABBITMQ_PORT),
    username: process.env.RABBITMQ_USER,
    password: process.env.RABBITMQ_PASSWORD,
  });

  const channel = await connection.createChannel();

  await channel.assertQueue(QUEUE_NAME, {
    durable: true,
  });

  await channel.consume(
    QUEUE_NAME,
    async (message) => {
      if (!message) {
        return;
      }

      try {
        const payload = JSON.parse(message.content.toString());

        console.log("New application:", payload);

        channel.ack(message);
      } catch (error) {
        console.error("Failed processing message:", error);

        channel.nack(message, false, false);
      }
    },
    {
      noAck: false,
    },
  );

  console.log(`Consumer listening on queue: ${QUEUE_NAME}`);
};

init().catch((error) => {
  console.error("Consumer failed:", error);

  process.exit(1);
});
