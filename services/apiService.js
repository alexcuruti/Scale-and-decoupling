const express = require('express');
const amqp = require('amqplib');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');

const app = express();
app.use(express.json());

const packageDefinition = protoLoader.loadSync('./proto/task.proto', {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true
});

const taskProto = grpc.loadPackageDefinition(packageDefinition).taskservice;
const client = new taskProto.TaskService('localhost:50051', grpc.credentials.createInsecure());

let channel;
async function setupRabbitMQ() {
  const connection = await amqp.connect('amqp://localhost:5672');
  channel = await connection.createChannel();
  await channel.assertQueue('task_queue');
  await channel.assertExchange('task_events', 'fanout');
}

app.post('/tasks', (req, res) => {
  client.createTask({ name: req.body.name }, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response);
  });
});

app.delete('/tasks/:id', (req, res) => {
  client.deleteTask({ id: req.params.id }, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json({ message: 'Task deleted' });
  });
});

app.get('/tasks', (req, res) => {
  client.getAllTasks({}, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response);
  });
});

app.get('/tasks/running', (req, res) => {
  client.getRunningTasks({}, (err, response) => {
    if (err) return res.status(500).json({ error: err.message });
    res.json(response);
  });
});

app.post('/tasks/:id/schedule', async (req, res) => {
  try {
    await channel.publish('task_events', '', Buffer.from(JSON.stringify({
      taskId: req.params.id,
      action: 'schedule'
    })));
    res.json({ message: 'Task scheduled' });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post('/tasks/:id/unschedule', async (req, res) => {
  try {
    await channel.publish('task_events', '', Buffer.from(JSON.stringify({
      taskId: req.params.id,
      action: 'unschedule'
    })));
    res.json({ message: 'Task unscheduled' });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});


async function startServer() {
  await setupRabbitMQ();

  app.listen(3000, () => {
    console.log('API Service running on port 3000');
  });
}

startServer();