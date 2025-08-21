import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class TaskProcessorTest {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Task Processor Test ===");

        TaskProcessor processor = new TaskProcessor(2, 3, 100);
        processor.startProcessing();

        // Test different priority submissions
        testPriorityProcessing(processor);

        // Test concurrent submission
        testConcurrentSubmission(processor);

        Thread.sleep(8000); // Let tasks process

        processor.stopProcessing();
        System.out.println("Task processing test completed");
    }

    private static void testPriorityProcessing(TaskProcessor processor) {
        System.out.println("\n=== Priority Processing Test ===");

        // Submit tasks with different priorities
        processor.submitTask("Critical system error", TaskProcessor.TaskPriority.URGENT);
        processor.submitTask("Regular log entry", TaskProcessor.TaskPriority.NORMAL);
        processor.submitTask("High priority alert", TaskProcessor.TaskPriority.HIGH);
        processor.submitTask("Background cleanup", TaskProcessor.TaskPriority.LOW);
        processor.submitTask("Another critical issue", TaskProcessor.TaskPriority.URGENT);
        processor.submitTask("Medium priority task", TaskProcessor.TaskPriority.NORMAL);

        System.out.println("Submitted 6 tasks with mixed priorities");
    }

    private static void testConcurrentSubmission(TaskProcessor processor) {
        System.out.println("\n=== Concurrent Submission Test ===");

        ExecutorService submitters = Executors.newFixedThreadPool(3);

        for (int i = 0; i < 3; i++) {
            final int submitterId = i;
            submitters.submit(() -> {
                TaskProcessor.TaskPriority[] priorities = TaskProcessor.TaskPriority.values();

                for (int j = 0; j < 8; j++) {
                    TaskProcessor.TaskPriority priority = priorities[j % priorities.length];
                    String taskContent = "Task from submitter " + submitterId + " #" + j;

                    boolean submitted = processor.submitTask(taskContent, priority);
                    if (!submitted) {
                        System.out.println("Failed to submit: " + taskContent);
                    }

                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            });
        }

        submitters.shutdown();
        try {
            submitters.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}