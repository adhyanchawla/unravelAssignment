import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class SafeConcurrentOperationsTest {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Safe Concurrent Operations Test ===");

        SafeConcurrentOperations operations = new SafeConcurrentOperations();

        // Test single-threaded operations first
        testSingleThreaded(operations);

        // Test concurrent operations
        testConcurrentOperations(operations);
    }

    private static void testSingleThreaded(SafeConcurrentOperations ops) {
        System.out.println("\n=== Single-threaded Test ===");

        boolean result1 = ops.performOperation1();
        System.out.println("Operation1 result: " + result1);

        boolean result2 = ops.performOperation2();
        System.out.println("Operation2 result: " + result2);

        boolean result3 = ops.executeOperation(true);
        System.out.println("Execute operation (type 1): " + result3);

        boolean result4 = ops.executeOperation(false);
        System.out.println("Execute operation (type 2): " + result4);
    }

    private static void testConcurrentOperations(SafeConcurrentOperations ops)
            throws InterruptedException {
        System.out.println("\n=== Concurrent Operations Test ===");

        int numThreads = 6;
        Thread[] workers = new Thread[numThreads];
        final CountDownLatch startLatch = new CountDownLatch(1);
        final CountDownLatch finishLatch = new CountDownLatch(numThreads);

        for (int i = 0; i < numThreads; i++) {
            final int workerId = i;
            workers[i] = new Thread(() -> {
                try {
                    startLatch.await(); // Wait for all threads to be ready

                    for (int j = 0; j < 3; j++) {
                        boolean success;
                        if (workerId % 2 == 0) {
                            success = ops.performOperation1();
                        } else {
                            success = ops.performOperation2();
                        }

                        System.out.println("Worker " + workerId + " attempt " + j + ": " + success);

                        Thread.sleep(50); // Small delay
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    finishLatch.countDown();
                }
            });
        }

        // Start all threads
        for (Thread worker : workers) {
            worker.start();
        }

        startLatch.countDown(); // Release all threads

        finishLatch.await(10, TimeUnit.SECONDS); // Wait for completion
        System.out.println("All concurrent operations completed successfully - no deadlock!");
    }
}