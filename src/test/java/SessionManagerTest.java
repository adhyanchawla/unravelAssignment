public class SessionManagerTest {
    public static void main(String[] args) {
        SessionManager sessionManager = new SessionManager();

        System.out.println("=== Session Manager Test ===");

        // Test login
        String loginResult1 = sessionManager.loginUser("user1");
        System.out.println("Login user1: " + loginResult1);

        String loginResult2 = sessionManager.loginUser("user2");
        System.out.println("Login user2: " + loginResult2);

        // Test duplicate login
        String duplicateLogin = sessionManager.loginUser("user1");
        System.out.println("Duplicate login user1: " + duplicateLogin);

        // Test session details
        try {
            String sessionInfo = sessionManager.getUserSessionInfo("user1");
            System.out.println("Session info: " + sessionInfo);
        } catch (Exception e) {
            System.out.println("Error: " + e.getMessage());
        }

        // Test logout
        String logoutResult = sessionManager.logoutUser("user1");
        System.out.println("Logout user1: " + logoutResult);

        // Test invalid operations
        String invalidLogout = sessionManager.logoutUser("nonexistent");
        System.out.println("Invalid logout: " + invalidLogout);

        try {
            sessionManager.getUserSessionInfo("nonexistent");
        } catch (Exception e) {
            System.out.println("Expected error: " + e.getMessage());
        }

        // Test concurrent access
        testConcurrentAccess(sessionManager);
    }

    private static void testConcurrentAccess(SessionManager manager) {
        System.out.println("\n=== Concurrent Access Test ===");

        Thread[] threads = new Thread[5];
        for (int i = 0; i < threads.length; i++) {
            final int userId = i;
            threads[i] = new Thread(() -> {
                String result = manager.loginUser("concurrent_user_" + userId);
                System.out.println("Thread " + userId + ": " + result);

                try {
                    Thread.sleep(100);
                    String logout = manager.logoutUser("concurrent_user_" + userId);
                    System.out.println("Thread " + userId + " logout: " + logout);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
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