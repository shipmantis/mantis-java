package com.shipmantis;

import static com.shipmantis.Wire.*;

import com.google.gson.*;
import java.io.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/** Bounded event queue and per-identity flag cache. Close flushes remaining events. */
public final class Analytics implements AutoCloseable {
  private static final System.Logger LOG = System.getLogger("com.shipmantis");
  private final Mantis client;
  private final Deque<JsonElement> queue = new ArrayDeque<>();
  private final ReentrantLock sending = new ReentrantLock();
  private final int batch;
  private final @Nullable ScheduledFuture<?> tick;
  private final Set<Consumer<Map<String, Object>>> listeners = new CopyOnWriteArraySet<>();
  private Map<String, Object> flags = Map.of();
  private final Map<String, Object> properties = new HashMap<>();
  private String id, session = UUID.randomUUID().toString();
  private long revision;
  private boolean closed, busy, disposed, pendingFlush;

  /** Starts a queue using the public ingestion endpoint. */
  public Analytics(String key) {
    this(
        "https://api.shipmantis.com", key, UUID.randomUUID().toString(), 20, Duration.ofSeconds(5));
  }

  /** Uses a custom host, identity, batch size and flush interval. */
  public Analytics(String url, String key, String distinctId, int batchSize, Duration interval) {
    if (batchSize < 1 || interval.isNegative())
      throw new IllegalArgumentException("Invalid batch settings");
    client = Mantis.builder(url, key).build();
    batch = Math.min(500, batchSize);
    id = distinctId;
    tick =
        interval.isZero()
            ? null
            : client.timer.scheduleWithFixedDelay(
                () -> auto(false), interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
  }

  private void auto(boolean fullOnly) {
    synchronized (this) {
      if (closed) return;
      if (busy) {
        if (!fullOnly) pendingFlush = true;
        return;
      }
      if (fullOnly ? queue.size() < batch : queue.isEmpty()) return;
      busy = true;
      if (!fullOnly) pendingFlush = false;
    }
    CompletableFuture<Void> work;
    try {
      work = drainAsync(fullOnly);
    } catch (RuntimeException e) {
      synchronized (this) {
        busy = false;
        pendingFlush = false;
      }
      return;
    }
    work.whenComplete((v, e) -> {
      boolean retryFlush = false;
      boolean retryFull = false;
      synchronized (this) {
        busy = false;
        if (e == null && !closed) {
          if (pendingFlush && !queue.isEmpty()) {
            pendingFlush = false;
            retryFlush = true;
          } else if (queue.size() >= batch) {
            retryFull = true;
          }
        } else {
          pendingFlush = false;
        }
      }
      if (retryFlush) auto(false);
      else if (retryFull) auto(true);
      if (e != null) {
        MantisException error = client.failure(e, "");
        LOG.log(
            System.Logger.Level.WARNING,
            "Mantis analytics delivery failed with status {0}",
            error.status());
        for (var listener : deliveryErrors) {
          try {
            listener.accept(error);
          } catch (RuntimeException ignored) {
          }
        }
      }
    });
  }

  /** Returns the active identity. */
  public synchronized String distinctId() {
    return id;
  }

  /** Returns the current session identifier. */
  public synchronized String sessionId() {
    return session;
  }

  /** Enqueues an event under the current identity. */
  public void capture(String event, Map<String, ?> data) {
    capture(event, data, null);
  }

  private boolean enqueueLocked(String event, Map<String, ?> data, @Nullable String person) {
    if (closed) throw new IllegalStateException("Analytics closed");
    var entry =
        JSON.toJsonTree(
            Map.of(
                "event",
                event,
                "properties",
                data,
                "distinctId",
                person == null ? id : person,
                "timestamp",
                Instant.now().toString(),
                "sessionId",
                session));
    if (queue.size() == 1000) queue.removeFirst();
    queue.addLast(entry);
    return queue.size() >= batch;
  }

  /** Enqueues an event with an optional identity for this event only. */
  public void capture(String event, Map<String, ?> data, @Nullable String person) {
    boolean trigger;
    synchronized (this) {
      trigger = enqueueLocked(event, data, person);
    }
    if (trigger) auto(true);
  }

  /** Records a throwable with structured stack frames. */
  public void captureException(
      Throwable exception, Map<String, ?> context, @Nullable String person) {
    Map<String, Object> data = new HashMap<>(context);
    data.put("$exception_type", exception.getClass().getName());
    data.put("$exception_message", client.clean(Objects.toString(exception.getMessage(), ""), ""));
    var frames = new JsonArray();
    for (var frame : exception.getStackTrace()) {
      var o = new JsonObject();
      if (frame.getFileName() != null) o.addProperty("filename", frame.getFileName());
      o.addProperty("function", frame.getClassName() + "." + frame.getMethodName());
      if (frame.getLineNumber() > 0) o.addProperty("lineno", frame.getLineNumber());
      frames.add(o);
    }
    var trace = new StringWriter();
    exception.printStackTrace(new PrintWriter(trace));
    data.put("$exception_frames", frames);
    data.put("$exception_stack_trace_raw", client.clean(trace.toString(), ""));
    capture("$exception", data, person);
  }

  private final Set<Consumer<Drop>> drops = new CopyOnWriteArraySet<>();
  private final Set<Consumer<MantisException>> deliveryErrors = new CopyOnWriteArraySet<>();

  /** A permanently rejected event. */
  public record Drop(int status, String event) {}

  /** Receives permanent rejections without disclosing event properties. */
  public Subscription onDrop(Consumer<Drop> listener) {
    drops.add(listener);
    return () -> drops.remove(listener);
  }

  /** Receives failed automatic batch deliveries. */
  public Subscription onDeliveryError(Consumer<MantisException> listener) {
    deliveryErrors.add(listener);
    return () -> deliveryErrors.remove(listener);
  }

  private void notifyDrops(List<Drop> dropped) {
    for (var drop : dropped) {
      LOG.log(
          System.Logger.Level.WARNING,
          "Mantis analytics dropped event {0} with status {1}",
          drop.event(),
          drop.status());
      for (var listener : drops) {
        try {
          listener.accept(drop);
        } catch (RuntimeException ignored) {
        }
      }
    }
  }

  private void sendBatch(List<JsonElement> events, int count, List<Drop> dropped) throws Exception {
    try {
      client.send("POST", "/v1/capture", Map.of("batch", events.subList(0, count)));
    } catch (MantisException e) {
      if (!Set.of(400, 413, 422).contains(e.status())) throw e;
      if (count > 1) {
        sendBatch(events, count / 2, dropped);
        sendBatch(events, count - count / 2, dropped);
      } else {
        dropped.add(
            new Drop(
                e.status(),
                client.clean(events.remove(0).getAsJsonObject().get("event").getAsString(), "")));
      }
      return;
    }
    events.subList(0, count).clear();
  }

  private void drain(boolean fullOnly) throws Exception {
    var dropped = new ArrayList<Drop>();
    sending.lockInterruptibly();
    try {
      int remaining;
      synchronized (this) {
        int size = queue.size();
        remaining = fullOnly ? (size / batch) * batch : size;
      }
      while (remaining > 0) {
        var events = new ArrayList<JsonElement>();
        synchronized (this) {
          if (fullOnly && queue.size() < batch) break;
          int limit = fullOnly ? batch : Math.min(batch, remaining);
          while (events.size() < limit && !queue.isEmpty()) {
            events.add(queue.removeFirst());
            remaining--;
          }
        }
        if (events.isEmpty()) break;
        try {
          sendBatch(events, events.size(), dropped);
        } catch (Exception e) {
          synchronized (this) {
            for (int i = events.size() - 1; i >= 0; i--) queue.addFirst(events.get(i));
            while (queue.size() > 1000) queue.removeFirst();
          }
          throw e;
        }
      }
    } finally {
      sending.unlock();
      notifyDrops(dropped);
    }
  }

  private CompletableFuture<Void> drainAsync(boolean fullOnly) {
    return client.async(() -> {
      drain(fullOnly);
      return null;
    });
  }

  /** Sends queued events in order and retains a failed batch. */
  public void flush() {
    Mantis.await(flushAsync());
  }

  /** Sends queued events in order and retains a failed batch. Returns a cancellable future. */
  public CompletableFuture<Void> flushAsync() {
    return drainAsync(false);
  }

  /** Associates the current identity with a person and refreshes flags. */
  public void identify(String person, Map<String, ?> data) {
    Mantis.await(identifyAsync(person, data));
  }

  /**
   * Associates the current identity with a person and refreshes flags. Returns a cancellable
   * future.
   */
  public CompletableFuture<Void> identifyAsync(String person, Map<String, ?> data) {
    return client.async(() -> {
      boolean trigger;
      long rev;
      Map<String, Object> snapshot;
      synchronized (this) {
        Map<String, Object> change = new HashMap<>();
        change.put("$anon_distinct_id", id);
        if (!data.isEmpty()) change.put("$set", data);
        trigger = enqueueLocked("$identify", change, person);
        id = person;
        properties.putAll(data);
        revision++;
        flags = Map.of();
        rev = revision;
        snapshot = new HashMap<>(properties);
      }
      if (trigger) auto(true);
      reload(rev, person, snapshot);
      return null;
    });
  }

  /** Rotates the anonymous and session ids and clears cached flags. */
  public void reset() {
    synchronized (this) {
      id = UUID.randomUUID().toString();
      session = UUID.randomUUID().toString();
      properties.clear();
      revision++;
      flags = Map.of();
    }
    listeners.forEach(l -> l.accept(Map.of()));
  }

  private Map<String, Object> decide(String person, Map<String, ?> data) throws Exception {
    var reply = client.post("/v1/decide", Map.of("distinctId", person, "properties", data));
    var entries = reply.get(reply.has("featureFlags") ? "featureFlags" : "flags");
    if (entries == null) return Map.of();
    var result = JSON.fromJson(entries, MAP);
    for (Object value : result.values())
      if (!(value instanceof Boolean || value instanceof String))
        throw new IllegalArgumentException("Invalid feature flag");
    return Map.copyOf(result);
  }

  /** Evaluates flags without changing the cached identity. */
  public Map<String, Object> flagsFor(String person, Map<String, ?> data) {
    return Mantis.await(flagsForAsync(person, data));
  }

  /** Evaluates flags without changing the cached identity. Returns a cancellable future. */
  public CompletableFuture<Map<String, Object>> flagsForAsync(String person, Map<String, ?> data) {
    return client.async(() -> {
      return decide(person, data);
    });
  }

  private Map<String, Object> reload() throws Exception {
    long rev;
    String person;
    Map<String, Object> data;
    synchronized (this) {
      rev = revision;
      person = id;
      data = new HashMap<>(properties);
    }
    return reload(rev, person, data);
  }

  private Map<String, Object> reload(long rev, String person, Map<String, Object> data)
      throws Exception {
    var result = decide(person, data);
    synchronized (this) {
      if (revision != rev || closed) return flags;
      flags = result;
    }
    listeners.forEach(l -> l.accept(result));
    return result;
  }

  /** Refreshes the flag cache. */
  public Map<String, Object> reloadFeatureFlags() {
    return Mantis.await(reloadFeatureFlagsAsync());
  }

  /** Refreshes the flag cache. Returns a cancellable future. */
  public CompletableFuture<Map<String, Object>> reloadFeatureFlagsAsync() {
    return client.async(() -> {
      return reload();
    });
  }

  /** Observes cache updates. */
  public Subscription onFeatureFlags(Consumer<Map<String, Object>> listener) {
    listeners.add(listener);
    return () -> listeners.remove(listener);
  }

  /** Returns a boolean, variant or null for an unknown flag. */
  public synchronized @Nullable Object getFeatureFlag(String name) {
    return flags.get(name);
  }

  /** Tests whether a flag is true or has a nonempty variant other than false. */
  public boolean isFeatureEnabled(String name) {
    Object value = getFeatureFlag(name);
    return Boolean.TRUE.equals(value)
        || value instanceof String s && !s.isEmpty() && !s.equals("false");
  }

  /** Stops collection and attempts delivery. A failed batch remains available to flush. */
  public void shutdown() {
    Mantis.await(shutdownAsync());
  }

  /** Stops collection and flushes asynchronously. */
  public CompletableFuture<Void> shutdownAsync() {
    synchronized (this) {
      closed = true;
      if (tick != null) tick.cancel(false);
      listeners.clear();
    }
    return flushAsync();
  }

  /** Ends collection, flushes and releases resources. */
  @Override
  public void close() {
    synchronized (this) {
      if (disposed) return;
      disposed = true;
    }
    try {
      shutdown();
    } finally {
      client.close();
    }
  }
}
