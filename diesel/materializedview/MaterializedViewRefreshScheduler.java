package diesel.materializedview;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Background scheduler for {@code REFRESH EVERY 'interval'} views (prompt4 #95).
 * One daemon thread drives all registered views; exceptions from a refresh are
 * logged by the caller and never stop the scheduler.
 */
public final class MaterializedViewRefreshScheduler {
    private static final Logger LOGGER = LoggerFactory.getLogger(MaterializedViewRefreshScheduler.class);


    private final Consumer<String> refreshTask;
    private final Map<String, ScheduledFuture<?>> tasks = new ConcurrentHashMap<>();
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "diesel-mv-refresh-scheduler");
        thread.setDaemon(true);
        return thread;
    });

    public MaterializedViewRefreshScheduler(Consumer<String> refreshTask) {
        this.refreshTask = refreshTask;
    }

    /** Registers (or replaces) the periodic refresh of one view. */
    public synchronized void schedule(String viewName, String interval) {
        unschedule(viewName);
        long millis = RefreshInterval.toMillis(interval);
        ScheduledFuture<?> future = executor.scheduleAtFixedRate(() -> {
            try {
                refreshTask.accept(viewName);
            } catch (RuntimeException e) {
                LOGGER.error("Periodic materialized view refresh failed for {}: {}", viewName, e.getMessage());
            }
        }, millis, millis, TimeUnit.MILLISECONDS);
        tasks.put(key(viewName), future);
    }

    /** Removes a view from the scheduler. */
    public synchronized void unschedule(String viewName) {
        ScheduledFuture<?> future = tasks.remove(key(viewName));
        if (future != null) {
            future.cancel(false);
        }
    }

    /** True when a view is registered. */
    public boolean isScheduled(String viewName) {
        return viewName != null && tasks.containsKey(key(viewName));
    }

    /** Number of registered views. */
    public int size() {
        return tasks.size();
    }

    /** Stops the scheduler and releases its thread. */
    public synchronized void stop() {
        tasks.values().forEach(future -> future.cancel(false));
        tasks.clear();
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static String key(String viewName) {
        return viewName.trim().toUpperCase(Locale.ROOT);
    }
}
