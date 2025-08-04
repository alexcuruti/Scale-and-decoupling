const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const Task = require('../models/task');
const amqp = require('amqplib');
const tasks = new Map();

const packageDefinition = protoLoader.loadSync('./proto/task.proto', {
  keepCase: true,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true
});

const taskProto = grpc.loadPackageDefinition(packageDefinition).taskservice;

function createTask(call, callback) {
  const task = new Task(call.request.name);
  tasks.set(task.id, task);
  callback(null, task);
}

function deleteTask(call, callback) {
  tasks.delete(call.request.id);
  callback(null, {});
}

function getAllTasks(call, callback) {
  callback(null, { tasks: Array.from(tasks.values()) });
}

function getRunningTasks(call, callback) {
  const runningTasks = Array.from(tasks.values()).filter(task => task.isRunning);
  callback(null, { tasks: runningTasks });
}

async function setupRabbitMQConsumer() {
  const connection = await amqp.connect('amqp://localhost:5672');
  const channel = await connection.createChannel();
  await channel.assertExchange('task_events', 'fanout');
  const q = await channel.assertQueue('msg queue', { durable: true });
  await channel.bindQueue(q.queue, 'task_events', '');

  channel.consume(q.queue, msg => {
    if (msg !== null) {
      const event = JSON.parse(msg.content.toString());

      const task = tasks.get(event.taskId);
      if (task) {
        if (event.action === 'schedule') {
          task.isRunning = true;
        } else if (event.action === 'unschedule') {
          task.isRunning = false;
        }
      }

      channel.ack(msg);
    }
    
  });
}

setupRabbitMQConsumer();


function startServer() {
  const server = new grpc.Server();
  server.addService(taskProto.TaskService.service, {
    createTask,
    deleteTask,
    getAllTasks,
    getRunningTasks
  });
  server.bindAsync('0.0.0.0:50051', grpc.ServerCredentials.createInsecure(), () => {
    console.log('Scheduler Service running on port 50051');
  });
}

startServer();