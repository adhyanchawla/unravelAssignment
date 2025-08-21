import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SessionManager {
    private final Logger log = LoggerFactory.getLogger(SessionManager.class);
    private final Map<String, UserSession> activeSessions = new ConcurrentHashMap<>();
    private final ReadWriteLock sessionLock = new ReentrantReadWriteLock();

    public class UserSession {
        private String sessionToken;
        private long loginTime;
        private long lastActivity;

        public UserSession(String token) {
            this.sessionToken = token;
            this.loginTime = System.currentTimeMillis();
            this.lastActivity = loginTime;
        }

        public void touchSession() {
            this.lastActivity = System.currentTimeMillis();
        }

        public String getToken() { return sessionToken; }
        public long getLoginTime() { return loginTime; }
        public long getLastActivity() { return lastActivity; }
    }

    public String loginUser(String userId) {
        if (userId == null || userId.trim().length() == 0) {
            log.warn("Login attempt with invalid userId");
            return "ERROR: Invalid user ID provided";
        }

        sessionLock.writeLock().lock();
        try {
            // Check if user already has active session
            UserSession existingSession = activeSessions.get(userId);
            if (existingSession != null) {
                existingSession.touchSession();
                log.info("User {} already logged in, refreshed session", userId);
                return "User already logged in. Token: " + existingSession.getToken();
            }

            // Create new session
            String sessionToken = generateSessionToken();
            UserSession newSession = new UserSession(sessionToken);
            activeSessions.put(userId, newSession);

            log.info("User {} logged in successfully with session {}", userId, sessionToken);
            return "Login OK. Session: " + sessionToken;

        } catch (Exception ex) {
            log.error("Login failed for user: " + userId, ex);
            return "Login failed - system error";
        } finally {
            sessionLock.writeLock().unlock();
        }
    }

    public String logoutUser(String userId) {
        if (userId == null || userId.isEmpty()) {
            return "Invalid user ID";
        }

        sessionLock.writeLock().lock();
        try {
            UserSession userSession = activeSessions.remove(userId);
            if (userSession == null) {
                log.warn("Logout attempt for non-logged-in user: {}", userId);
                return "User was not logged in";
            }

            log.info("User {} logged out successfully", userId);
            return "Logout completed";

        } catch (Exception ex) {
            log.error("Error during logout for user: " + userId, ex);
            return "Logout failed";
        } finally {
            sessionLock.writeLock().unlock();
        }
    }

    public String getUserSessionInfo(String userId) {
        if (userId == null || userId.trim().isEmpty()) {
            throw new IllegalArgumentException("User ID cannot be empty");
        }

        sessionLock.readLock().lock();
        try {
            UserSession session = activeSessions.get(userId);
            if (session == null) {
                throw new RuntimeException("No active session found for user: " + userId);
            }

            session.touchSession();
            long sessionDuration = System.currentTimeMillis() - session.getLoginTime();
            return String.format("User: %s, Token: %s, Duration: %d ms",
                    userId, session.getToken(), sessionDuration);

        } finally {
            sessionLock.readLock().unlock();
        }
    }

    private String generateSessionToken() {
        return "SID_" + UUID.randomUUID().toString().replace("-", "");
    }

    // Cleanup old sessions
    public void removeStaleSessions(long maxInactiveMs) {
        sessionLock.writeLock().lock();
        try {
            long currentTime = System.currentTimeMillis();
            Iterator<Map.Entry<String, UserSession>> iter = activeSessions.entrySet().iterator();

            int removedCount = 0;
            while (iter.hasNext()) {
                Map.Entry<String, UserSession> entry = iter.next();
                UserSession session = entry.getValue();

                if (currentTime - session.getLastActivity() > maxInactiveMs) {
                    iter.remove();
                    removedCount++;
                }
            }

            if (removedCount > 0) {
                log.info("Cleaned up {} stale sessions", removedCount);
            }
        } finally {
            sessionLock.writeLock().unlock();
        }
    }
}