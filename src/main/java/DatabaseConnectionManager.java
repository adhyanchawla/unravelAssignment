package com.webapp.database;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Component
public class DatabaseConnectionManager {
    private static final Logger log = LoggerFactory.getLogger(DatabaseConnectionManager.class);

    private HikariDataSource dbPool;
    private HikariPoolMXBean poolMonitor;
    private final ScheduledExecutorService monitoringService;

    // Metrics tracking
    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicLong slowRequests = new AtomicLong(0);
    private final AtomicLong timeoutErrors = new AtomicLong(0);

    private static final long SLOW_REQUEST_MS = 800;
    private static final long VERY_SLOW_REQUEST_MS = 3000;

    public DatabaseConnectionManager() {
        this.monitoringService = Executors.newSingleThreadScheduledExecutor();
        setupConnectionPool();
        startMonitoring();
    }

    private void setupConnectionPool() {
        HikariConfig config = new HikariConfig();

        // Database settings
        config.setJdbcUrl("jdbc:mysql://localhost:3306/mydb");
        config.setUsername("dbuser");
        config.setPassword("dbpassword");
        config.setDriverClassName("com.mysql.cj.jdbc.Driver");

        // Pool configuration - start conservative
        config.setMaximumPoolSize(15);
        config.setMinimumIdle(3);
        config.setConnectionTimeout(8000); // 8 seconds
        config.setIdleTimeout(240000); // 4 minutes
        config.setMaxLifetime(900000); // 15 minutes
        config.setLeakDetectionThreshold(45000); // 45 seconds

        // Performance settings
        config.setAutoCommit(true);
        config.setConnectionTestQuery("SELECT 1");
        config.setValidationTimeout(2500);

        // MySQL optimizations
        config.addDataSourceProperty("cachePrepStmts", "true");
        config.addDataSourceProperty("prepStmtCacheSize", "200");
        config.addDataSourceProperty("prepStmtCacheSqlLimit", "1024");
        config.addDataSourceProperty("useServerPrepStmts", "true");
        config.addDataSourceProperty("useLocalSessionState", "true");
        config.addDataSourceProperty("rewriteBatchedStatements", "true");
        config.addDataSourceProperty("cacheResultSetMetadata", "true");
        config.addDataSourceProperty("cacheServerConfiguration", "true");
        config.addDataSourceProperty("elideSetAutoCommits", "true");
        config.addDataSourceProperty("maintainTimeStats", "false");

        this.dbPool = new HikariDataSource(config);
        this.poolMonitor = dbPool.getHikariPoolMXBean();

        log.info("Database connection pool initialized with {} max connections",
                config.getMaximumPoolSize());
    }

    public Connection getConnection() throws SQLException {
        totalRequests.incrementAndGet();
        long startTime = System.currentTimeMillis();

        try {
            Connection conn = dbPool.getConnection();
            long elapsedMs = System.currentTimeMillis() - startTime;

            if (elapsedMs > SLOW_REQUEST_MS) {
                slowRequests.incrementAndGet();
                log.warn("Slow connection acquisition: {}ms", elapsedMs);

                if (elapsedMs > VERY_SLOW_REQUEST_MS) {
                    log.error("Very slow connection: {}ms. Pool status: {}",
                            elapsedMs, getCurrentPoolStatus());
                    // Consider adjusting pool size
                    adjustPoolSizeIfNeeded();
                }
            }

            return conn;

        } catch (SQLException ex) {
            if (ex.getMessage().contains("timeout")) {
                timeoutErrors.incrementAndGet();
                log.error("Connection timeout. Pool status: {}", getCurrentPoolStatus());
                adjustPoolSizeIfNeeded();
            }
            throw ex;
        }
    }

    public void closeConnection(Connection conn) {
        if (conn != null) {
            try {
                if (!conn.isClosed()) {
                    conn.close();
                }
            } catch (SQLException ex) {
                log.warn("Error closing connection: {}", ex.getMessage());
            }
        }
    }

    private void startMonitoring() {
        monitoringService.scheduleAtFixedRate(this::logPoolStatistics, 45, 45, TimeUnit.SECONDS);
        monitoringService.scheduleAtFixedRate(this::adjustPoolSizeIfNeeded, 4, 4, TimeUnit.MINUTES);
    }

    private void logPoolStatistics() {
        try {
            int activeConns = poolMonitor.getActiveConnections();
            int idleConns = poolMonitor.getIdleConnections();
            int totalConns = poolMonitor.getTotalConnections();
            int waitingThreads = poolMonitor.getThreadsAwaitingConnection();

            log.info("Pool stats - Active: {}, Idle: {}, Total: {}, Waiting: {}, Max: {}",
                    activeConns, idleConns, totalConns, waitingThreads, dbPool.getMaximumPoolSize());

            // Alert on high utilization
            double utilization = (double) activeConns / dbPool.getMaximumPoolSize();
            if (utilization > 0.85) {
                log.warn("High pool utilization: {:.1f}%", utilization * 100);
            }

            // Alert on waiting threads
            if (waitingThreads > 0) {
                log.warn("Threads waiting for connections: {}", waitingThreads);
            }

        } catch (Exception ex) {
            log.error("Error during pool monitoring", ex);
        }
    }

    private void adjustPoolSizeIfNeeded() {
        try {
            int currentMaxSize = dbPool.getMaximumPoolSize();
            int activeConns = poolMonitor.getActiveConnections();
            int waitingThreads = poolMonitor.getThreadsAwaitingConnection();

            double currentUtilization = (double) activeConns / currentMaxSize;
            long recentTimeouts = timeoutErrors.get();
            long recentSlowRequests = slowRequests.get();

            boolean shouldIncrease = false;
            boolean shouldDecrease = false;

            // Increase pool if:
            // - High utilization with waiting threads
            // - Recent timeouts
            // - Many slow requests
            if ((currentUtilization > 0.9 && waitingThreads > 0) ||
                    recentTimeouts > 0 ||
                    (recentSlowRequests > totalRequests.get() * 0.15)) {
                shouldIncrease = true;
            }

            // Decrease pool if:
            // - Low utilization without waiting threads
            // - Excess idle connections
            else if (currentUtilization < 0.4 && waitingThreads == 0 &&
                    poolMonitor.getIdleConnections() > currentMaxSize * 0.6) {
                shouldDecrease = true;
            }

            if (shouldIncrease && currentMaxSize < 35) {
                int newSize = Math.min(currentMaxSize + 3, 35);
                dbPool.setMaximumPoolSize(newSize);
                log.info("Increased pool size: {} -> {}", currentMaxSize, newSize);

            } else if (shouldDecrease && currentMaxSize > 8) {
                int newSize = Math.max(currentMaxSize - 2, 8);
                dbPool.setMaximumPoolSize(newSize);
                log.info("Decreased pool size: {} -> {}", currentMaxSize, newSize);
            }

            // Reset counters for next evaluation period
            timeoutErrors.set(0);
            slowRequests.set(0);
            totalRequests.set(0);

        } catch (Exception ex) {
            log.error("Error during pool size adjustment", ex);
        }
    }

    private String getCurrentPoolStatus() {
        return String.format("Active: %d, Idle: %d, Total: %d, Waiting: %d, Max: %d",
                poolMonitor.getActiveConnections(),
                poolMonitor.getIdleConnections(),
                poolMonitor.getTotalConnections(),
                poolMonitor.getThreadsAwaitingConnection(),
                dbPool.getMaximumPoolSize());
    }

    public DataSource getDataSource() {
        return dbPool;
    }

    public void shutdownPool() {
        monitoringService.shutdown();
        try {
            if (!monitoringService.awaitTermination(3, TimeUnit.SECONDS)) {
                monitoringService.shutdownNow();
            }
        } catch (InterruptedException ex) {
            monitoringService.shutdownNow();
            Thread.currentThread().interrupt();
        }

        if (dbPool != null && !dbPool.isClosed()) {
            dbPool.close();
            log.info("Database connection pool shutdown completed");
        }
    }
}

