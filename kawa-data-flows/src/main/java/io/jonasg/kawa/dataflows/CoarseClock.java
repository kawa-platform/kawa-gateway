package io.jonasg.kawa.dataflows;

/// The time as epoch milliseconds, cheap enough to read on every request. It may lag by up to a second.
@FunctionalInterface
public interface CoarseClock {

    long millis();
}
