package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

public class MetricsRegistryImpl implements MetricsRegistry {

    private final ConcurrentMap<String, MetricFamily> families = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total: " + name);
        }
        return (Counter) register(id, MetricType.COUNTER, null);
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Reserved gauge name suffix: " + name);
        }
        return (Gauge) register(id, MetricType.GAUGE, null);
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds: " + name);
        }
        long[] bounds = upperBoundsNanos.clone();
        if (bounds.length < 1 || bounds.length > 20) {
            throw new IllegalArgumentException("Timer must have between 1 and 20 bounds");
        }
        for (int index = 0; index < bounds.length; index++) {
            if (bounds[index] < 0 || (index > 0 && bounds[index] <= bounds[index - 1])) {
                throw new IllegalArgumentException("Timer bounds must be nonnegative and strictly increasing");
            }
        }
        return (Timer) register(id, MetricType.TIMER, bounds);
    }

    @Override
    public String scrape() {
        StringBuilder output = new StringBuilder();
        for (var familyEntry : families.entrySet()) {
            MetricFamily family = familyEntry.getValue();
            var series = family.metrics.entrySet().iterator();
            if (!series.hasNext()) {
                continue;
            }
            String type = switch (family.type) {
                case COUNTER -> "counter";
                case GAUGE -> "gauge";
                case TIMER -> "histogram";
            };
            output.append("# TYPE ").append(familyEntry.getKey()).append(' ').append(type).append('\n');
            while (series.hasNext()) {
                var entry = series.next();
                MetricId id = entry.getKey();
                switch (family.type) {
                    case COUNTER -> appendSample(output, id.name(), id.tags(), null,
                            Long.toString(((Counter) entry.getValue()).count()));
                    case GAUGE -> appendSample(output, id.name(), id.tags(), null,
                            Long.toString(((Gauge) entry.getValue()).get()));
                    case TIMER -> appendTimer(output, id, family.upperBoundsNanos,
                            ((Timer) entry.getValue()).snapshot());
                }
            }
        }
        return output.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        Subscription subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return subscription;
    }

    private Metric register(MetricId id, MetricType type, long[] upperBoundsNanos) {
        MetricFamily family = families.computeIfAbsent(id.name(),
                ignored -> new MetricFamily(type, upperBoundsNanos));
        if (family.type != type || !Arrays.equals(family.upperBoundsNanos, upperBoundsNanos)) {
            throw new IllegalArgumentException("Conflicting metric definition: " + id.name());
        }
        Metric existing = family.metrics.get(id);
        if (existing != null) {
            return existing;
        }
        Metric created = switch (type) {
            case COUNTER -> new CounterImpl();
            case GAUGE -> new GaugeImpl();
            case TIMER -> new TimerImpl(family.upperBoundsNanos);
        };
        existing = family.metrics.putIfAbsent(id, created);
        if (existing != null) {
            return existing;
        }
        for (Subscription subscription : subscriptions) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
        return created;
    }

    private static void appendTimer(StringBuilder output, MetricId id, long[] bounds, TimerSnapshot snapshot) {
        for (int index = 0; index < bounds.length; index++) {
            appendSample(output, id.name() + "_bucket", id.tags(), seconds(bounds[index]),
                    Long.toString(snapshot.cumulativeBuckets().get(index)));
        }
        appendSample(output, id.name() + "_bucket", id.tags(), "+Inf", Long.toString(snapshot.count()));
        appendSample(output, id.name() + "_count", id.tags(), null, Long.toString(snapshot.count()));
        appendSample(output, id.name() + "_sum", id.tags(), null, seconds(snapshot.totalNanos()));
    }

    private static void appendSample(StringBuilder output, String name, Map<String, String> tags,
                                     String upperBound, String value) {
        output.append(name);
        if (!tags.isEmpty() || upperBound != null) {
            output.append('{');
            boolean first = true;
            for (var tag : tags.entrySet()) {
                if (!first) {
                    output.append(',');
                }
                output.append(tag.getKey()).append("=\"").append(escape(tag.getValue())).append('"');
                first = false;
            }
            if (upperBound != null) {
                if (!first) {
                    output.append(',');
                }
                output.append("le=\"").append(upperBound).append('"');
            }
            output.append('}');
        }
        output.append(' ').append(value).append('\n');
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    private interface Metric {
    }

    private static final class MetricFamily {
        private final MetricType type;
        private final long[] upperBoundsNanos;
        private final ConcurrentMap<MetricId, Metric> metrics = new ConcurrentHashMap<>();

        private MetricFamily(MetricType type, long[] upperBoundsNanos) {
            this.type = type;
            this.upperBoundsNanos = upperBoundsNanos;
        }
    }

    private final class Subscription implements Registration {
        private final RegistrationListener listener;

        private Subscription(RegistrationListener listener) {
            this.listener = listener;
        }

        @Override
        public void close() {
            subscriptions.remove(this);
        }
    }

    private static final class CounterImpl implements Counter, Metric {
        private final LongAdder value = new LongAdder();

        @Override
        public void increment() {
            value.increment();
        }

        @Override
        public long count() {
            return value.sum();
        }
    }

    private static final class GaugeImpl implements Gauge, Metric {
        private final AtomicLong value = new AtomicLong();

        @Override
        public void set(long value) {
            this.value.set(value);
        }

        @Override
        public long get() {
            return value.get();
        }
    }

    private static final class TimerImpl implements Timer, Metric {
        private final long[] upperBoundsNanos;
        private final AtomicReference<TimerSnapshot> state;

        private TimerImpl(long[] upperBoundsNanos) {
            this.upperBoundsNanos = upperBoundsNanos;
            state = new AtomicReference<>(new TimerSnapshot(0, 0, 0,
                    Collections.nCopies(upperBoundsNanos.length + 1, 0L)));
        }

        @Override
        public void record(long nanos) {
            if (nanos < 0) {
                throw new IllegalArgumentException("Timer measurement must be nonnegative");
            }
            TimerSnapshot previous;
            TimerSnapshot updated;
            do {
                previous = state.get();
                var buckets = new ArrayList<>(previous.cumulativeBuckets());
                for (int index = 0; index < upperBoundsNanos.length; index++) {
                    if (nanos <= upperBoundsNanos[index]) {
                        buckets.set(index, buckets.get(index) + 1);
                    }
                }
                buckets.set(upperBoundsNanos.length, previous.count() + 1);
                updated = new TimerSnapshot(previous.count() + 1, previous.totalNanos() + nanos,
                        Math.max(previous.maxNanos(), nanos), buckets);
            } while (!state.compareAndSet(previous, updated));
        }

        @Override
        public TimerSnapshot snapshot() {
            return state.get();
        }
    }
}
