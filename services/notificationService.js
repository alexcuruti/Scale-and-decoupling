const amqp = require('amqplib');

async function setupNotificationConsumer() {
  try {
    const connection = await amqp.connect('amqp://localhost:5672');
    const channel = await connection.createChannel();

    await channel.assertExchange('task_events', 'fanout');

    const q = await channel.assertQueue('', { exclusive: true });

    await channel.bindQueue(q.queue, 'task_events', '');

    console.log("Notification Service waiting for messages in %s. To exit press CTRL+C", q.queue);

    channel.consume(q.queue, msg => {
      if (msg !== null) {
        const event = JSON.parse(msg.content.toString());
        console.log("Notification Service received event:", event);

        channel.ack(msg);
      }
    }, {
      noAck: false
    });
  } catch (error) {
    console.error("Error setting up Notification Service RabbitMQ:", error);
  }
}

setupNotificationConsumer();