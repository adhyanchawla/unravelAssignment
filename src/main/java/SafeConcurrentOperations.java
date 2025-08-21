import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SafeConcurrentOperations {
    private static final Logger log = LoggerFactory.getLogger(SafeConcurrentOperations.class);

    private final Lock resourceLock1 = new ReentrantLock();
    private final Lock resourceLock2 = new ReentrantLock();
    private final AtomicInteger operation1Count = new AtomicInteger(0);
    private final AtomicInteger operation2Count = new AtomicInteger(0);

    private static final long LOCK_WAIT_TIMEOUT = 800;

    // Always acquire locks in consistent order to prevent deadlock
    public boolean performOperation1() {
        boolean lock1Held = false;
        boolean lock2Held = false;

        try {
            // Acquire lock1 first
            lock1Held = resourceLock1.tryLock(LOCK_WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
            if (!lock1Held) {
                log.warn("Operation1: Could not acquire lock1");
                return false;
            }

            // Then acquire lock2
            lock2Held = resourceLock2.tryLock(LOCK_WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
            if (!lock2Held) {
                log.warn("Operation1: Could not acquire lock2");
                return false;
            }

            // Do the work
            Thread.sleep(75); // Simulate processing
            int count = operation1Count.incrementAndGet();
            log.info("Operation1 completed successfully, count: {}", count);
            return true;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Operation1 was interrupted");
            return false;
        } finally {
            // Release locks in reverse order
            if (lock2Held) {
                resourceLock2.unlock();
            }
            if (lock1Held) {
                resourceLock1.unlock();
            }
        }
    }

    public boolean performOperation2() {
        boolean lock1Held = false;
        boolean lock2Held = false;

        try {
            // Acquire lock1 first (same order as operation1)
            lock1Held = resourceLock1.tryLock(LOCK_WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
            if (!lock1Held) {
                log.warn("Operation2: Could not acquire lock1");
                return false;
            }

            // Then acquire lock2
            lock2Held = resourceLock2.tryLock(LOCK_WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
            if (!lock2Held) {
                log.warn("Operation2: Could not acquire lock2");
                return false;
            }

            // Do the work
            Thread.sleep(90); // Simulate processing
            int count = operation2Count.incrementAndGet();
            log.info("Operation2 completed successfully, count: {}", count);
            return true;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Operation2 was interrupted");
            return false;
        } finally {
            // Release locks in reverse order
            if (lock2Held) {
                resourceLock2.unlock();
            }
            if (lock1Held) {
                resourceLock1.unlock();
            }
        }
    }

    // Alternative single method approach
    public boolean executeOperation(boolean isFirstType) {
        boolean lock1Held = false;
        boolean lock2Held = false;

        try {
            lock1Held = resourceLock1.tryLock(LOCK_WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
            if (!lock1Held) {
                log.warn("{}: Failed to get lock1", isFirstType ? "Op1" : "Op2");
                return false;
            }

            lock2Held = resourceLock2.tryLock(LOCK_WAIT_TIMEOUT, TimeUnit.MILLISECONDS);
            if (!lock2Held) {
                log.warn("{}: Failed to get lock2", isFirstType ? "Op1" : "Op2");
                return false;
            }

            // Simulate work
            Thread.sleep(40 + (int)(Math.random() * 80));

            if (isFirstType) {
                int count = operation1Count.incrementAndGet();
                log.info("Operation1 done, executions: {}", count);
            } else {
                int count = operation2Count.incrementAndGet();
                log.info("Operation2 done, executions: {}", count);
            }

            return true;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("{}: Thread interrupted", isFirstType ? "Op1" : "Op2");
            return false;
        } finally {
            if (lock2Held) {
                resourceLock2.unlock();
            }
            if (lock1Held) {
                resourceLock1.unlock();
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        SafeConcurrentOperations ops = new SafeConcurrentOperations();
        int numThreads = 8;
        Thread[] workers = new Thread[numThreads];

        log.info("Starting concurrent operations test with {} threads", numThreads);

        for (int i = 0; i < numThreads; i++) {
            final int threadNum = i;
            workers[i] = new Thread(() -> {
                String workerName = "Worker-" + threadNum;
                Thread.currentThread().setName(workerName);

                for (int j = 0; j < 4; j++) {
                    boolean success;
                    if (threadNum % 2 == 0) {
                        success = ops.performOperation1();
                    } else {
                        success = ops.performOperation2();
                    }

                    if (!success) {
                        log.error("{}: Operation failed on attempt {}", workerName, j);
                    }

                    try {
                        Thread.sleep(20); // Brief pause between operations
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            });
        }

        // Start all threads
        for (Thread worker : workers) {
            worker.start();
        }

        // Wait for completion
        for (Thread worker : workers) {
            worker.join();
        }

        log.info("Test completed successfully!");
        log.info("Operation1 total executions: {}", ops.operation1Count.get());
        log.info("Operation2 total executions: {}", ops.operation2Count.get());
    }
}
