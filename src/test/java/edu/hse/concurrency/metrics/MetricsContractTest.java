package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class MetricsContractTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void rejectsInvalidNamesTagsAndSuffixesWithoutRegisteringAnything() {
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());

        for (String name : List.of("", "9requests_total", "bad-name_total", "a:b_total", "имя_total")) {
            assertThrows(IllegalArgumentException.class, () -> registry.counter(name, Map.of()));
        }
        for (String key : List.of("", "9tag", "bad-key", "__internal", "le")) {
            assertThrows(IllegalArgumentException.class,
                    () -> registry.counter("requests_total", Map.of(key, "value")));
        }
        for (String suffix : List.of("_total", "_seconds", "_bucket", "_count", "_sum")) {
            assertThrows(IllegalArgumentException.class, () -> registry.gauge("metric" + suffix, Map.of()));
        }
        assertThrows(IllegalArgumentException.class, () -> registry.counter("requests", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> registry.timer("request_total", Map.of(), 1));
        assertEquals("", registry.scrape());
        assertEquals(0, notifications.get());
    }

    @Test
    void checksEveryNullBeforeInvalidValues() {
        var nullKey = new HashMap<String, String>();
        nullKey.put(null, "value");
        var nullValue = new HashMap<String, String>();
        nullValue.put("invalid-tag", null);

        for (Map<String, String> tags : List.of(nullKey, nullValue)) {
            assertThrows(NullPointerException.class, () -> registry.counter("bad-name", tags));
            assertThrows(NullPointerException.class, () -> registry.gauge("bad-name", tags));
            assertThrows(NullPointerException.class, () -> registry.timer("bad-name", tags, -1));
        }
        assertThrows(NullPointerException.class, () -> registry.counter(null, Map.of()));
        assertThrows(NullPointerException.class, () -> registry.gauge(null, Map.of()));
        assertThrows(NullPointerException.class, () -> registry.timer(null, Map.of(), -1));
        assertThrows(NullPointerException.class, () -> registry.counter("bad-name", null));
        assertThrows(NullPointerException.class, () -> registry.gauge("bad-name", null));
        assertThrows(NullPointerException.class, () -> registry.timer("bad-name", null, -1));
        assertThrows(NullPointerException.class, () -> registry.timer("bad-name", Map.of(), (long[]) null));
        assertThrows(NullPointerException.class, () -> registry.onRegistration(null));
        assertEquals("", registry.scrape());
    }

    @Test
    void invalidBoundsAndConflictsLeaveTheRegistryUnchanged() {
        for (long[] bounds : List.of(new long[0], new long[21], new long[]{-1},
                new long[]{1, 1}, new long[]{2, 1})) {
            assertThrows(IllegalArgumentException.class,
                    () -> registry.timer("request_seconds", Map.of(), bounds));
            assertEquals("", registry.scrape());
        }

        long[] bounds = {0, 10, Long.MAX_VALUE};
        Timer timer = registry.timer("request_seconds", Map.of(), bounds);
        bounds[1] = 20;
        timer.record(Long.MAX_VALUE);
        String before = registry.scrape();
        assertThrows(IllegalArgumentException.class,
                () -> registry.timer("request_seconds", Map.of(), bounds));
        assertThrows(IllegalArgumentException.class,
                () -> registry.timer("request_seconds", Map.of("route", "/new"), bounds));
        assertThrows(IllegalArgumentException.class, () -> timer.record(-1));
        assertEquals(before, registry.scrape());
        assertSame(timer, registry.timer("request_seconds", Map.of(), 0, 10, Long.MAX_VALUE));
        assertEquals(new TimerSnapshot(1, Long.MAX_VALUE, Long.MAX_VALUE, List.of(0L, 0L, 1L, 1L)),
                timer.snapshot());
        assertDoesNotThrow(() -> registry.timer("other_seconds", Map.of(), 20));
    }

    @Test
    void acceptsTwentyBoundsAndIncludesExactBoundaries() {
        long[] bounds = new long[20];
        for (int index = 0; index < bounds.length; index++) {
            bounds[index] = index;
        }
        Timer timer = registry.timer("request_seconds", Map.of(), bounds);
        for (long bound : bounds) {
            timer.record(bound);
        }
        TimerSnapshot snapshot = timer.snapshot();
        assertEquals(20, snapshot.count());
        assertEquals(190, snapshot.totalNanos());
        assertEquals(19, snapshot.maxNanos());
        for (int index = 0; index < bounds.length; index++) {
            assertEquals(index + 1L, snapshot.cumulativeBuckets().get(index));
        }
        assertEquals(20L, snapshot.cumulativeBuckets().getLast());
    }

    @Test
    void metricKeysIgnoreTagOrderAndPublishImmutableCopies() {
        var tags = new LinkedHashMap<String, String>();
        tags.put("route", "/orders");
        tags.put("method", "GET");
        var reversed = new LinkedHashMap<String, String>();
        reversed.put("method", "GET");
        reversed.put("route", "/orders");
        var ids = new ArrayList<MetricId>();
        registry.onRegistration((id, type) -> ids.add(id));

        Counter counter = registry.counter("requests_total", tags);
        Gauge gauge = registry.gauge("queue_size", tags);
        Timer timer = registry.timer("request_seconds", tags, 1);
        tags.clear();
        assertSame(counter, registry.counter("requests_total", reversed));
        assertSame(gauge, registry.gauge("queue_size", reversed));
        assertSame(timer, registry.timer("request_seconds", reversed, 1));
        assertEquals(3, ids.size());
        for (MetricId id : ids) {
            assertEquals(reversed, id.tags());
            assertThrows(UnsupportedOperationException.class, () -> id.tags().put("node", "a"));
        }
    }

    @Test
    void snapshotsCopyTheirBucketsAndNeverChange() {
        var buckets = new ArrayList<>(List.of(1L, 1L));
        TimerSnapshot snapshot = new TimerSnapshot(1, 3, 3, buckets);
        buckets.set(0, 100L);
        assertEquals(List.of(1L, 1L), snapshot.cumulativeBuckets());
        assertThrows(UnsupportedOperationException.class, () -> snapshot.cumulativeBuckets().set(0, 2L));

        Timer timer = registry.timer("request_seconds", Map.of(), 3);
        timer.record(3);
        TimerSnapshot previous = timer.snapshot();
        timer.record(5);
        assertEquals(snapshot, previous);
        assertEquals(new TimerSnapshot(2, 8, 5, List.of(1L, 2L)), timer.snapshot());
    }

    @Test
    void scrapeFormatsSecondsExactlyAndOrdersBuckets() {
        Timer timer = registry.timer("request_seconds", Map.of(), 0, 1, 1_000_000_000, Long.MAX_VALUE);
        timer.record(0);
        timer.record(1);
        timer.record(1_000_000_000);

        assertEquals("""
                # TYPE request_seconds histogram
                request_seconds_bucket{le="0"} 1
                request_seconds_bucket{le="0.000000001"} 2
                request_seconds_bucket{le="1"} 3
                request_seconds_bucket{le="9223372036.854775807"} 3
                request_seconds_bucket{le="+Inf"} 3
                request_seconds_count 3
                request_seconds_sum 1.000000001
                """, registry.scrape());
    }

    @Test
    void scrapeIncludesZeroValuesAndOneTypeLinePerFamily() {
        assertEquals("", registry.scrape());
        registry.counter("requests_total", Map.of());
        registry.counter("requests_total", Map.of("route", ""));
        registry.gauge("queue_size", Map.of());
        registry.timer("request_seconds", Map.of(), 1);

        List<String> lines = registry.scrape().lines().toList();
        assertEquals(10, lines.size());
        assertEquals(1, lines.stream().filter("# TYPE requests_total counter"::equals).count());
        assertTrue(lines.containsAll(List.of("requests_total 0", "requests_total{route=\"\"} 0",
                "# TYPE queue_size gauge", "queue_size 0", "# TYPE request_seconds histogram",
                "request_seconds_bucket{le=\"0.000000001\"} 0", "request_seconds_bucket{le=\"+Inf\"} 0",
                "request_seconds_count 0", "request_seconds_sum 0")));
        int typeIndex = lines.indexOf("# TYPE requests_total counter");
        assertTrue(lines.get(typeIndex + 1).startsWith("requests_total"));
        assertTrue(lines.get(typeIndex + 2).startsWith("requests_total"));
    }

    @Test
    void scrapeEscapesTagsAndKeepsLongValuesExact() {
        registry.gauge("queue_size", Map.of("text", "путь\\\"\n\\n")).set(Long.MIN_VALUE);
        assertEquals("# TYPE queue_size gauge\n"
                + "queue_size{text=\"путь\\\\\\\"\\n\\\\n\"} -9223372036854775808\n", registry.scrape());
    }

    @Test
    void callbacksAreSynchronousAndExceptionsDoNotCancelRegistration() {
        Thread registeringThread = Thread.currentThread();
        var events = new ArrayList<MetricType>();
        registry.onRegistration((id, type) -> {
            throw new IllegalStateException("subscriber failure");
        });
        Registration subscription = registry.onRegistration((id, type) -> {
            assertSame(registeringThread, Thread.currentThread());
            events.add(type);
            assertTrue(registry.scrape().contains("# TYPE " + id.name()));
        });

        registry.counter("requests_total", Map.of());
        registry.counter("requests_total", Map.of());
        registry.gauge("queue_size", Map.of());
        registry.timer("request_seconds", Map.of(), 1);
        assertEquals(List.of(MetricType.COUNTER, MetricType.GAUGE, MetricType.TIMER), events);
        subscription.close();
        subscription.close();
        assertDoesNotThrow(() -> registry.counter("other_total", Map.of()));
        assertEquals(3, events.size());
    }

    @Test
    void reentrantRegistrationsNotifyAndDuplicateSubscriptionsAreIndependent() {
        var events = new ArrayList<String>();
        RegistrationListener listener = (id, type) -> events.add(id.name());
        Registration first = registry.onRegistration(listener);
        Registration second = registry.onRegistration(listener);
        registry.onRegistration((id, type) -> {
            if (id.name().equals("outer_total")) {
                registry.counter("inner_total", Map.of());
            }
        });

        registry.counter("outer_total", Map.of());
        assertEquals(List.of("outer_total", "outer_total", "inner_total", "inner_total"), events);
        first.close();
        first.close();
        registry.counter("next_total", Map.of());
        assertEquals("next_total", events.getLast());
        assertEquals(5, events.size());
        second.close();
        registry.counter("last_total", Map.of());
        assertEquals(5, events.size());
        assertEquals(Set.of("outer_total", "inner_total", "next_total"), Set.copyOf(events));
    }
}
