import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.lang.ref.SoftReference;
import java.util.Map;
import java.util.Iterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MemoryManager {
    private static final Logger log = LoggerFactory.getLogger(MemoryManager.class);
    private static final Map<String, SoftReference<SessionCache>> sessionCache = new ConcurrentHashMap<>();
    private static final AtomicLong memoryUsage = new AtomicLong(0);
    private static final ScheduledExecutorService cleanupTask = Executors.newSingleThreadScheduledExecutor();

    // Memory limits
    private static final long MAX_MEMORY_LIMIT = 150 * 1024 * 1024; // 150MB
    private static final long CLEANUP_THRESHOLD = 120 * 1024 * 1024; // 120MB

    static {
        // Run cleanup every 3 minutes
        cleanupTask.scheduleAtFixedRate(MemoryManager::doMemoryCleanup, 3, 3, TimeUnit.MINUTES);
    }

    public static class SessionCache {
        private final byte[] cacheData;
        private final long createdAt;
        private volatile long accessedAt;

        public SessionCache(String sessionId, int sizeInMB) {
            this.cacheData = new byte[sizeInMB * 1024 * 1024];
            this.createdAt = System.currentTimeMillis();
            this.accessedAt = createdAt;
        }

        public void markAccessed() {
            this.accessedAt = System.currentTimeMillis();
        }

        public byte[] getCachedData() {
            markAccessed();
            return cacheData;
        }

        public long getDataSize() { return cacheData.length; }
        public long getAge() { return System.currentTimeMillis() - createdAt; }
        public long getIdleTime() { return System.currentTimeMillis() - accessedAt; }
    }

    public static boolean cacheSessionData(String sessionId) {
        return cacheSessionData(sessionId, 8); // Default 8MB
    }

    public static boolean cacheSessionData(String sessionId, int sizeInMB) {
        if (sessionId == null || sessionId.trim().length() == 0) {
            log.warn("Attempted to cache data with empty session ID");
            return false;
        }

        long requestedBytes = sizeInMB * 1024L * 1024L;

        // Check if we're approaching memory limits
        if (memoryUsage.get() + requestedBytes > MAX_MEMORY_LIMIT) {
            log.warn("Memory limit approaching, triggering cleanup for session: {}", sessionId);
            doEmergencyCleanup();

            if (memoryUsage.get() + requestedBytes > MAX_MEMORY_LIMIT) {
                log.error("Cannot cache session data - memory limit exceeded");
                return false;
            }
        }

        try {
            SessionCache cache = new SessionCache(sessionId, sizeInMB);
            SoftReference<SessionCache> softRef = new SoftReference<>(cache);

            SoftReference<SessionCache> oldCache = sessionCache.put(sessionId, softRef);
            if (oldCache != null) {
                SessionCache oldData = oldCache.get();
                if (oldData != null) {
                    memoryUsage.addAndGet(-oldData.getDataSize());
                }
            }

            memoryUsage.addAndGet(requestedBytes);
            log.debug("Cached session data: {} ({}MB), total memory: {}MB",
                    sessionId, sizeInMB, memoryUsage.get() / 1024 / 1024);

            return true;

        } catch (OutOfMemoryError e) {
            log.error("OOM while caching session: {}", sessionId);
            doEmergencyCleanup();
            return false;
        }
    }

    public static boolean removeCachedSession(String sessionId) {
        if (sessionId == null) return false;

        SoftReference<SessionCache> ref = sessionCache.remove(sessionId);
        if (ref != null) {
            SessionCache cache = ref.get();
            if (cache != null) {
                long freedMemory = cache.getDataSize();
                memoryUsage.addAndGet(-freedMemory);
                log.debug("Removed cached session: {}, freed: {}MB",
                        sessionId, freedMemory / 1024 / 1024);
                return true;
            }
        }
        return false;
    }

    public static SessionCache getSessionCache(String sessionId) {
        SoftReference<SessionCache> ref = sessionCache.get(sessionId);
        if (ref != null) {
            SessionCache cache = ref.get();
            if (cache != null) {
                cache.markAccessed();
                return cache;
            } else {
                // Reference was garbage collected
                sessionCache.remove(sessionId);
            }
        }
        return null;
    }

    private static void doMemoryCleanup() {
        log.debug("Starting scheduled memory cleanup");
        int cleanedSessions = 0;
        long freedBytes = 0;

        Iterator<Map.Entry<String, SoftReference<SessionCache>>> iter =
                sessionCache.entrySet().iterator();

        while (iter.hasNext()) {
            Map.Entry<String, SoftReference<SessionCache>> entry = iter.next();
            SoftReference<SessionCache> ref = entry.getValue();
            SessionCache cache = ref.get();

            if (cache == null) {
                // Already GC'd
                iter.remove();
                continue;
            }

            // Remove sessions idle for more than 45 minutes
            if (cache.getIdleTime() > TimeUnit.MINUTES.toMillis(45)) {
                freedBytes += cache.getDataSize();
                memoryUsage.addAndGet(-cache.getDataSize());
                iter.remove();
                cleanedSessions++;
            }
        }

        if (cleanedSessions > 0) {
            log.info("Cleanup completed: {} sessions removed, {}MB freed",
                    cleanedSessions, freedBytes / 1024 / 1024);
        }

        // Force GC if memory usage is still high
        if (memoryUsage.get() > CLEANUP_THRESHOLD) {
            log.info("Memory usage high ({}MB), suggesting GC", memoryUsage.get() / 1024 / 1024);
            System.gc();
        }
    }

    private static void doEmergencyCleanup() {
        log.warn("Emergency cleanup triggered");

        sessionCache.entrySet().removeIf(entry -> {
            SoftReference<SessionCache> ref = entry.getValue();
            SessionCache cache = ref.get();

            if (cache == null) return true;

            // Remove sessions idle for more than 20 minutes during emergency
            if (cache.getIdleTime() > TimeUnit.MINUTES.toMillis(20)) {
                memoryUsage.addAndGet(-cache.getDataSize());
                return true;
            }

            return false;
        });

        System.gc();
    }

    public static long getCurrentMemoryUsage() {
        return memoryUsage.get();
    }

    public static void shutdown() {
        cleanupTask.shutdown();
        sessionCache.clear();
        memoryUsage.set(0);
    }
}