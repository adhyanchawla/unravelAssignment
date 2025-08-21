import com.webapp.database.DatabaseConnectionManager;

import java.sql.Connection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class DatabaseConnectionManagerTest {
    public static void main(String[] args) {
        System.out.println("=== Database Connection Manager Test ===");

        // Note: This requires actual database setup
        // For demo purposes, we'll show the test structure

        try {
            DatabaseConnectionManager dbManager = new DatabaseConnectionManager();

            // Test single connection
            testSingleConnection(dbManager);

            // Test concurrent connections
            testConcurrentConnections(dbManager);

            // Cleanup
            dbManager.shutdownPool();

        } catch (Exception e) {
            System.out.println("Database test requires MySQL setup: " + e.getMessage());
            System.out.println("Please configure database connection details in the code");
        }
    }

    private static void testSingleConnection(DatabaseConnectionManager manager) {
        System.out.println("\n=== Single Connection Test ===");

        try {
            Connection conn = manager.getConnection();
            System.out.println("Got connection: " + (conn != null));

            // Simulate some work
            Thread.sleep(100);

            manager.closeConnection(conn);
            System.out.println("Connection closed successfully");

        } catch (Exception e) {
            System.out.println("Connection test failed: " + e.getMessage());
        }
    }

    private static void testConcurrentConnections(DatabaseConnectionManager manager) {
        System.out.println("\n=== Concurrent Connections Test ===");

        ExecutorService executor = Executors.newFixedThreadPool(10);
        CountDownLatch latch = new CountDownLatch(10);

        for (int i = 0; i < 10; i++) {
            final int threadId = i;
            executor.submit(() -> {
                try {
                    Connection conn = manager.getConnection();
                    System.out.println("Thread " + threadId + " got connection");

                    // Simulate database work
                    Thread.sleep(200 + (int)(Math.random() * 300));

                    manager.closeConnection(conn);
                    System.out.println("Thread " + threadId + " closed connection");

                } catch (Exception e) {
                    System.out.println("Thread " + threadId + " failed: " + e.getMessage());
                } finally {
                    latch.countDown();
                }
            });
        }

        try {
            latch.await(10, TimeUnit.SECONDS);
            executor.shutdown();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
