package io.jonasg.kawa.dataflows;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/// A [CoarseClock] that reads the system time once a second on a thread of its own.
public final class TickingClock implements CoarseClock, AutoCloseable {

    private final ScheduledExecutorService ticker =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("kawa-coarse-clock").daemon().factory());
    private volatile long millis = System.currentTimeMillis();

    public TickingClock() {
        ticker.scheduleAtFixedRate(() -> millis = System.currentTimeMillis(), 1, 1, TimeUnit.SECONDS);
    }

    @Override
    public long millis() {
        return millis;
    }

    @Override
    public void close() {
        ticker.shutdownNow();
    }
}
