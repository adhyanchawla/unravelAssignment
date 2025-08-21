public class MemoryManagerTest {
    public static void main(String[] args) {
        System.out.println("=== Memory Manager Test ===");

        // Test basic caching
        boolean result1 = MemoryManager.cacheSessionData("session1", 5);
        System.out.println("Cache session1 (5MB): " + result1);

        boolean result2 = MemoryManager.cacheSessionData("session2", 10);
        System.out.println("Cache session2 (10MB): " + result2);

        // Check memory usage
        long memoryUsed = MemoryManager.getCurrentMemoryUsage();
        System.out.println("Current memory usage: " + (memoryUsed / 1024 / 1024) + "MB");

        // Test retrieval
        MemoryManager.SessionCache cache1 = MemoryManager.getSessionCache("session1");
        if (cache1 != null) {
            System.out.println("Retrieved session1 cache, size: " +
                    (cache1.getDataSize() / 1024 / 1024) + "MB");
        }

        // Test removal
        boolean removed = MemoryManager.removeCachedSession("session1");
        System.out.println("Removed session1: " + removed);

        System.out.println("Memory after removal: " +
                (MemoryManager.getCurrentMemoryUsage() / 1024 / 1024) + "MB");

        // Test memory limits
        testMemoryLimits();

        // Test concurrent access
        testConcurrentCaching();

        // Shutdown cleanup
        MemoryManager.shutdown();
    }

    private static void testMemoryLimits() {
        System.out.println("\n=== Memory Limits Test ===");

        // Try to cache large amounts
        for (int i = 0; i < 20; i++) {
            boolean result = MemoryManager.cacheSessionData("large_session_" + i, 15);
            System.out.println("Cache large session " + i + ": " + result);
            if (!result) {
                System.out.println("Hit memory limit at session " + i);
                break;
            }
        }
    }

    private static void testConcurrentCaching() {
        System.out.println("\n=== Concurrent Caching Test ===");

        Thread[] threads = new Thread[3];
        for (int i = 0; i < threads.length; i++) {
            final int threadId = i;
            threads[i] = new Thread(() -> {
                for (int j = 0; j < 5; j++) {
                    String sessionId = "thread_" + threadId + "_session_" + j;
                    boolean cached = MemoryManager.cacheSessionData(sessionId, 3);
                    System.out.println("Thread " + threadId + " cached " + sessionId + ": " + cached);

                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            });
        }

        for (Thread t : threads) {
            t.start();
        }

        for (Thread t : threads) {
            try {
                t.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}