package diesel.concurrency;

import diesel.ConfigLoader;

import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public final class VirtualThreadScheduler {

    private VirtualThreadScheduler() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static ExecutorService newLibpqExecutor(ThreadModeSelector.Mode mode) {
        if (mode == null || mode == ThreadModeSelector.Mode.PLATFORM) {
            return Executors.newCachedThreadPool();
        }
        return newClientExecutor(mode);
    }

    public static ExecutorService newClientExecutor(ThreadModeSelector.Mode mode) {
        return newClientExecutor(mode,
                ConfigLoader.getInt("server.pool.size", 100),
                ConfigLoader.getInt("server.queue.capacity", 100),
                ConfigLoader.getConcurrencyMaxVirtualThreads());
    }

    public static ExecutorService newClientExecutor(ThreadModeSelector.Mode mode,
                                                   int poolSize, int queueCapacity, int maxVirtual) {
        ThreadModeSelector.Mode effective = mode == null ? ThreadModeSelector.Mode.PLATFORM : mode;
        if (effective == ThreadModeSelector.Mode.PLATFORM) {
            return new ThreadPoolExecutor(
                    poolSize, poolSize, 0L, TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(queueCapacity),
                    new ThreadPoolExecutor.AbortPolicy());
        }
        ExecutorService delegate = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("diesel-client-", 0).factory());
        if (effective == ThreadModeSelector.Mode.HYBRID) {
            return new BoundedVirtualExecutor(delegate, Math.max(1, maxVirtual));
        }
        return delegate;
    }

    private static final class BoundedVirtualExecutor extends AbstractExecutorService {
        private final ExecutorService delegate;
        private final Semaphore permits;

        private BoundedVirtualExecutor(ExecutorService delegate, int maxVirtual) {
            this.delegate = delegate;
            this.permits = new Semaphore(maxVirtual);
        }

        int availablePermits() {
            return permits.availablePermits();
        }

        @Override
        public void execute(Runnable command) {
            if (!permits.tryAcquire()) {
                throw new RejectedExecutionException("virtual thread concurrency limit reached");
            }
            try {
                delegate.execute(() -> {
                    try {
                        command.run();
                    } finally {
                        permits.release();
                    }
                });
            } catch (RuntimeException | Error e) {
                permits.release();
                throw e;
            }
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }

        @Override
        public List<Runnable> shutdownNow() {
            return delegate.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return delegate.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return delegate.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return delegate.awaitTermination(timeout, unit);
        }
    }
}
