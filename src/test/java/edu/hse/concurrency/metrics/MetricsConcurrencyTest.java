package edu.hse.concurrency.metrics;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class MetricsConcurrencyTest {

    private final MetricsRegistry registry = new MetricsRegistryImpl();

    @Test
    void concurrentRegistrationReturnsTheSameObjectsAndNotifiesOnce() throws Exception {
        var notifications = new ConcurrentHashMap<MetricId, AtomicInteger>();
        var instances = new ConcurrentLinkedQueue<List<Object>>();
        registry.onRegistration((id, type) ->
                notifications.computeIfAbsent(id, ignored -> new AtomicInteger()).incrementAndGet());

        runConcurrently(16, worker -> {
            Map<String, String> tags = Map.of("route", "/orders");
            Counter counter = registry.counter("requests_total", tags);
            Gauge gauge = registry.gauge("queue_size", tags);
            Timer timer = registry.timer("request_seconds", tags, 0, 7);
            instances.add(List.of(counter, gauge, timer));
            for (int iteration = 0; iteration < 1_000; iteration++) {
                counter.increment();
                timer.record(7);
            }
        });

        List<Object> first = instances.element();
        for (List<Object> instance : instances) {
            for (int index = 0; index < first.size(); index++) {
                assertSame(first.get(index), instance.get(index));
            }
        }
        assertEquals(16_000, ((Counter) first.get(0)).count());
        assertEquals(new TimerSnapshot(16_000, 112_000, 7, List.of(0L, 16_000L, 16_000L)),
                ((Timer) first.get(2)).snapshot());
        assertEquals(3, notifications.size());
        notifications.values().forEach(count -> assertEquals(1, count.get()));
    }

    @Test
    void concurrentTimerFamiliesChooseOnlyOneSetOfBounds() throws Exception {
        var accepted = new ConcurrentLinkedQueue<Long>();
        var rejected = new AtomicInteger();
        var notifications = new AtomicInteger();
        registry.onRegistration((id, type) -> notifications.incrementAndGet());

        runConcurrently(16, worker -> {
            long bound = worker % 2 == 0 ? 10 : 20;
            try {
                registry.timer("request_seconds", Map.of("worker", Integer.toString(worker)), bound);
                accepted.add(bound);
            } catch (IllegalArgumentException expected) {
                rejected.incrementAndGet();
            }
        });

        assertEquals(8, accepted.size());
        assertEquals(8, rejected.get());
        assertEquals(8, notifications.get());
        assertEquals(1, Set.copyOf(accepted).size());
        assertEquals(8, registry.scrape().lines().filter(line -> line.startsWith("request_seconds_count")).count());
    }

    @Test
    void gaugeReadersSeeOnlyWholePublishedValues() throws Exception {
        Gauge gauge = registry.gauge("queue_size", Map.of());
        long first = 0x55555555AAAAAAAAL;
        long second = 0xAAAAAAAA55555555L;
        runConcurrently(8, worker -> {
            for (int iteration = 0; iteration < 20_000; iteration++) {
                if (worker < 4) {
                    gauge.set(worker % 2 == 0 ? first : second);
                } else {
                    long observed = gauge.get();
                    assertTrue(observed == 0 || observed == first || observed == second);
                }
            }
        });
        try (var executor = Executors.newSingleThreadExecutor()) {
            executor.submit(() -> gauge.set(Long.MIN_VALUE)).get(5, TimeUnit.SECONDS);
            assertEquals(Long.MIN_VALUE, gauge.get());
            gauge.set(Long.MAX_VALUE);
            assertEquals(Long.MAX_VALUE, executor.submit(gauge::get).get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void timerSnapshotsStayConsistentDuringConcurrentRecords() throws Exception {
        Timer timer = registry.timer("request_seconds", Map.of(), 0, 6, 7, 8);
        timer.record(7);
        TimerSnapshot frozen = timer.snapshot();
        runConcurrently(6, worker -> {
            for (int iteration = 0; iteration < 5_000; iteration++) {
                if (worker < 4) {
                    timer.record(7);
                } else {
                    assertConstantDurationSnapshot(timer.snapshot());
                }
            }
        });

        TimerSnapshot result = timer.snapshot();
        assertConstantDurationSnapshot(result);
        assertEquals(20_001, result.count());
        assertEquals(new TimerSnapshot(1, 7, 7, List.of(0L, 0L, 1L, 1L, 1L)), frozen);
    }

    @Test
    void timerKeepsAllDifferentMeasurementsUnderContention() throws Exception {
        Timer timer = registry.timer("request_seconds", Map.of(), 0, 1, 2);
        runConcurrently(4, worker -> {
            for (int iteration = 0; iteration < 2_000; iteration++) {
                timer.record(worker);
            }
        });
        assertEquals(new TimerSnapshot(8_000, 12_000, 3, List.of(2_000L, 4_000L, 6_000L, 8_000L)),
                timer.snapshot());
    }

    @Test
    void scrapeKeepsPreexistingSeriesAndConsistentHistogramsDuringWrites() throws Exception {
        Timer timer = registry.timer("request_seconds", Map.of(), 6, 7);
        Counter counter = registry.counter("requests_total", Map.of());
        for (int index = 0; index < 20; index++) {
            registry.gauge("queue_size", Map.of("series", Integer.toString(index)));
        }
        runConcurrently(6, worker -> {
            if (worker < 4) {
                for (int iteration = 0; iteration < 200; iteration++) {
                    counter.increment();
                    timer.record(7);
                    registry.counter("dynamic_total", Map.of("series", worker + "_" + iteration)).increment();
                }
            } else {
                for (int iteration = 0; iteration < 100; iteration++) {
                    String scrape = registry.scrape();
                    List<String> lines = scrape.lines().toList();
                    assertTrue(scrape.endsWith("\n"));
                    assertEquals(20, lines.stream().filter(line -> line.startsWith("queue_size{")).count());
                    assertEquals(1, lines.stream().filter("# TYPE request_seconds histogram"::equals).count());
                    long count = sample(lines, "request_seconds_count");
                    assertEquals(count, sample(lines, "request_seconds_bucket{le=\"+Inf\"}"));
                    assertEquals(count, sample(lines, "request_seconds_bucket{le=\"0.000000007\"}"));
                    assertEquals(0, sample(lines, "request_seconds_bucket{le=\"0.000000006\"}"));
                    String total = lines.stream().filter(line -> line.startsWith("request_seconds_sum "))
                            .findFirst().orElseThrow().substring("request_seconds_sum ".length());
                    assertEquals(count * 7, new java.math.BigDecimal(total).movePointRight(9).longValueExact());
                    assertTrue(lines.stream().anyMatch(line -> line.startsWith("requests_total ")));
                }
            }
        });
        assertEquals(800, counter.count());
        assertEquals(800, timer.snapshot().count());
        assertEquals(800, registry.scrape().lines().filter(line -> line.startsWith("dynamic_total{")).count());
    }

    @Test
    void publicationPrecedesCallbacksAndClosingDoesNotCancelQueuedNotifications() throws Exception {
        var callbackStarted = new CountDownLatch(1);
        var releaseCallback = new CountDownLatch(1);
        var oldEvents = new ConcurrentLinkedQueue<String>();
        var newEvents = new ConcurrentLinkedQueue<String>();
        registry.onRegistration((id, type) -> {
            if (id.name().equals("blocked_total")) {
                callbackStarted.countDown();
                await(releaseCallback);
            }
        });
        Registration oldSubscription = registry.onRegistration((id, type) -> oldEvents.add(id.name()));

        try (var executor = Executors.newFixedThreadPool(2)) {
            Future<Counter> creating = executor.submit(() -> registry.counter("blocked_total", Map.of()));
            try {
                await(callbackStarted);
                Counter published = executor.submit(() -> registry.counter("blocked_total", Map.of()))
                        .get(5, TimeUnit.SECONDS);
                published.increment();
                assertFalse(creating.isDone());
                assertTrue(registry.scrape().contains("blocked_total 1\n"));
                oldSubscription.close();
                oldSubscription.close();
                registry.onRegistration((id, type) -> newEvents.add(id.name()));
                executor.submit(() -> registry.counter("other_total", Map.of())).get(5, TimeUnit.SECONDS);
                releaseCallback.countDown();
                assertSame(published, creating.get(5, TimeUnit.SECONDS));
            } finally {
                releaseCallback.countDown();
            }
        }
        assertEquals(List.of("blocked_total"), List.copyOf(oldEvents));
        assertEquals(List.of("other_total"), List.copyOf(newEvents));
    }

    @Test
    void callbacksCanWaitForAnotherThreadUsingTheRegistry() throws Exception {
        var notifications = new ConcurrentLinkedQueue<String>();
        try (var executor = Executors.newSingleThreadExecutor()) {
            registry.onRegistration((id, type) -> {
                notifications.add(id.name());
                if (id.name().equals("outer_total")) {
                    try {
                        executor.submit(() -> registry.counter("inner_total", Map.of())).get(5, TimeUnit.SECONDS);
                    } catch (Exception failure) {
                        throw new AssertionError(failure);
                    }
                }
            });
            registry.counter("outer_total", Map.of());
        }
        assertEquals(List.of("outer_total", "inner_total"), List.copyOf(notifications));
    }

    @Test
    void concurrentCloseIsIdempotent() throws Exception {
        var notifications = new AtomicInteger();
        Registration subscription = registry.onRegistration((id, type) -> notifications.incrementAndGet());
        registry.counter("before_total", Map.of());
        runConcurrently(8, worker -> subscription.close());
        registry.counter("after_total", Map.of());
        assertEquals(1, notifications.get());
    }

    private static void assertConstantDurationSnapshot(TimerSnapshot snapshot) {
        assertEquals(snapshot.count() * 7, snapshot.totalNanos());
        assertEquals(7, snapshot.maxNanos());
        assertEquals(List.of(0L, 0L, snapshot.count(), snapshot.count(), snapshot.count()),
                snapshot.cumulativeBuckets());
    }

    private static long sample(List<String> lines, String name) {
        String prefix = name + " ";
        String line = lines.stream().filter(candidate -> candidate.startsWith(prefix)).findFirst().orElseThrow();
        return Long.parseLong(line.substring(prefix.length()));
    }

    private static void runConcurrently(int workers, IntConsumer action) throws Exception {
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(workers)) {
            var tasks = new ArrayList<Future<?>>();
            for (int worker = 0; worker < workers; worker++) {
                int workerIndex = worker;
                tasks.add(executor.submit(() -> {
                    await(start);
                    action.accept(workerIndex);
                }));
            }
            start.countDown();
            for (Future<?> task : tasks) {
                task.get(20, TimeUnit.SECONDS);
            }
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS), "Timed out waiting for another task");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }
}
