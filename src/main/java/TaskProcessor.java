import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TaskProcessor {
    private static final Logger log = LoggerFactory.getLogger(TaskProcessor.class);

    public enum TaskPriority {
        URGENT(1), HIGH(2), NORMAL(3), LOW(4);

        private final int level;
        TaskPriority(int level) { this.level = level; }
        public int getLevel() { return level; }
    }

    public static class ProcessingTask implements Comparable<ProcessingTask> {
        private final String taskContent;
        private final TaskPriority priority;
        private final long submittedAt;
        private final long taskSequence;

        private static final AtomicLong sequenceGen = new AtomicLong(0);

        public ProcessingTask(String content, TaskPriority priority) {
            this.taskContent = content;
            this.priority = priority;
            this.submittedAt = System.currentTimeMillis();
            this.taskSequence = sequenceGen.getAndIncrement();
        }

        @Override
        public int compareTo(ProcessingTask other) {
            int priorityDiff = Integer.compare(this.priority.getLevel(), other.priority.getLevel());
            if (priorityDiff != 0) return priorityDiff;

            // Same priority - FIFO order
            return Long.compare(this.taskSequence, other.taskSequence);
        }

        public String getContent() { return taskContent; }
        public TaskPriority getPriority() { return priority; }
        public long getWaitTime() { return System.currentTimeMillis() - submittedAt; }
    }

    private final PriorityBlockingQueue<ProcessingTask> taskQueue;
    private final ExecutorService producerThreads;
    private final ExecutorService consumerThreads;
    private final AtomicBoolean isRunning;
    private final Semaphore starvationControl;

    public TaskProcessor(int numProducers, int numConsumers, int maxQueueSize) {
        this.taskQueue = new PriorityBlockingQueue<>(maxQueueSize);
        this.producerThreads = Executors.newFixedThreadPool(numProducers);
        this.consumerThreads = Executors.newFixedThreadPool(numConsumers);
        this.isRunning = new AtomicBoolean(true);
        this.starvationControl = new Semaphore(1);
    }

    public boolean submitTask(String taskContent, TaskPriority priority) {
        if (!isRunning.get()) return false;

        ProcessingTask task = new ProcessingTask(taskContent, priority);
        boolean queued = taskQueue.offer(task, 800, TimeUnit.MILLISECONDS);

        if (queued) {
            log.debug("Task queued: {} [{}]", taskContent, priority);
        } else {
            log.warn("Failed to queue task: {}", taskContent);
        }

        return queued;

    }

    private ProcessingTask takeNextTask() throws InterruptedException {
        // Anti-starvation mechanism
        if (taskQueue.size() > 8 && starvationControl.tryAcquire()) {
            try {
                // Occasionally process lower priority tasks
                ProcessingTask[] allTasks = taskQueue.toArray(new ProcessingTask[0]);
                if (allTasks.length > 0) {
                    for (int i = allTasks.length - 1; i >= 0; i--) {
                        ProcessingTask task = allTasks[i];
                        if (task.getPriority() == TaskPriority.LOW ||
                                task.getPriority() == TaskPriority.NORMAL) {
                            if (taskQueue.remove(task)) {
                                return task;
                            }
                        }
                    }
                }
            } finally {
                starvationControl.release();
            }
        }

        return taskQueue.poll(1500, TimeUnit.MILLISECONDS);
    }

    public void startProcessing() {
        for (int i = 0; i < ((ThreadPoolExecutor) consumerThreads).getCorePoolSize(); i++) {
            consumerThreads.submit(new TaskConsumer(i));
        }
    }

    private class TaskConsumer implements Runnable {
        private final int workerId;

        public TaskConsumer(int workerId) {
            this.workerId = workerId;
        }

        @Override
        public void run() {
            log.info("Task consumer {} started", workerId);

            while (isRunning.get() || !taskQueue.isEmpty()) {
                try {
                    ProcessingTask task = takeNextTask();
                    if (task != null) {
                        executeTask(task);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }

            log.info("Task consumer {} stopped", workerId);
        }

        private void executeTask(ProcessingTask task) {
            try {
                // Different processing times based on priority
                int processingMs = switch (task.getPriority()) {
                    case URGENT -> 30;
                    case HIGH -> 80;
                    case NORMAL -> 150;
                    case LOW -> 250;
                };

                Thread.sleep(processingMs);

                log.info("Worker {} completed: {} [{}] (waited: {}ms)",
                        workerId, task.getContent(), task.getPriority(), task.getWaitTime());

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.error("Task execution failed: " + task.getContent(), e);
            }
        }
    }

    public void stopProcessing() {
        isRunning.set(false);

        producerThreads.shutdown();
        consumerThreads.shutdown();

        try {
            if (!producerThreads.awaitTermination(3, TimeUnit.SECONDS)) {
                producerThreads.shutdownNow();
            }
            if (!consumerThreads.awaitTermination(3, TimeUnit.SECONDS)) {
                consumerThreads.shutdownNow();
            }
        } catch (InterruptedException e) {
            producerThreads.shutdownNow();
            consumerThreads.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public int getPendingTaskCount() {
        return taskQueue.size();
    }
}

// Demo application
class TaskProcessingDemo {
    public static void main(String[] args) throws InterruptedException {
        TaskProcessor processor = new TaskProcessor(2, 3, 50);

        processor.startProcessing();

        // Simulate task generation
        ExecutorService taskGenerators = Executors.newFixedThreadPool(2);

        for (int i = 0; i < 2; i++) {
            final int generatorId = i;
            taskGenerators.submit(() -> {
                for (int j = 0; j < 15; j++) {
                    TaskProcessor.TaskPriority priority =
                            TaskProcessor.TaskPriority.values()[j % 4];
                    processor.submitTask("Task from gen" + generatorId + "#" + j, priority);

                    try {
                        Thread.sleep(80);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            });
        }

        Thread.sleep(12000); // Let it run for 12 seconds

        taskGenerators.shutdown();
        processor.stopProcessing();
    }
}