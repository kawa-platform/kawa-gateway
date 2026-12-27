package io.jonasg.kawa.dataflows;

import org.jspecify.annotations.Nullable;

import java.util.HashSet;
import java.util.Set;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/// The distinct values one thread has seen, which other threads may read while it adds to them.
final class Distinct {

    private static final VarHandle HEAD;

    static {
        try {
            HEAD = MethodHandles.lookup().findVarHandle(Distinct.class, "head", Node.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final int limit;
    /// Only used by the writing thread.
    private final Set<String> seen = new HashSet<>();
    private @Nullable Node head;

    /// @param limit how many values are kept; later new ones are dropped
    Distinct(int limit) {
        this.limit = limit;
    }

    /// Only the owning thread may call this.
    void add(@Nullable String value) {
        if (value != null && !seen.contains(value) && seen.size() < limit) {
            seen.add(value);
            HEAD.setRelease(this, new Node(value, head));
        }
    }

    /// Adds the values to `target` while it holds fewer than the limit.
    void addTo(Set<String> target) {
        for (Node node = (Node) HEAD.getAcquire(this); node != null && target.size() < limit; node = node.next()) {
            target.add(node.value());
        }
    }

    private record Node(String value, @Nullable Node next) {
    }
}
