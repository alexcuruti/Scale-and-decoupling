class Task {
  constructor(name) {
    this.id = Date.now().toString();
    this.name = name;
    this.isRunning = false;
  }
}

module.exports = Task;