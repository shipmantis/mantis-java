package com.shipmantis;

import static com.shipmantis.Wire.*;

import com.google.gson.*;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/** Thread-safe project client. Close it to stop active work and live subscriptions. */
public final class Mantis implements AutoCloseable {
  /** Starts configuring an authenticated project client. */
  public static Builder builder(String url, String key) {
    return new Builder(url, key);
  }

  /** Connection options copied on build. */
  public static final class Builder {
    final String url, key;
    String branch = "";
    Duration timeout = Duration.ofSeconds(30);
    @Nullable Supplier<? extends CompletionStage<@Nullable String>> token;

    private Builder(String url, String key) {
      this.url = url.replaceFirst("/+$", "");
      this.key = key;
    }

    /** Targets a schema branch. */
    public Builder branch(String value) {
      branch = value;
      return this;
    }

    /** Sets the API and join timeout. */
    public Builder timeout(Duration value) {
      if (value.toMillis() < 1) throw new IllegalArgumentException("Expected a positive timeout");
      timeout = value;
      return this;
    }

    /** Resolves a fresh identity per request or join, overriding stored sessions. */
    public Builder userToken(Supplier<? extends CompletionStage<@Nullable String>> source) {
      token = source;
      return this;
    }

    /** Creates an independent client. */
    public Mantis build() {
      return new Mantis(this);
    }
  }

  final String url, key, branch;
  final Duration timeout;
  final @Nullable Supplier<? extends CompletionStage<@Nullable String>> tokens;
  final HttpClient http;
  final ScheduledThreadPoolExecutor timer =
      new ScheduledThreadPoolExecutor(1, r -> thread(r, "timer"));
  final ExecutorService workers = Executors.newCachedThreadPool(r -> thread(r, "worker"));
  private final Set<CompletableFuture<?>> pending = ConcurrentHashMap.newKeySet();
  final Live live = new Live(this);
  private final Auth auth = new Auth(this);
  private final Storage storage = new Storage(this);
  private final Video video = new Video(this);
  private volatile boolean closed;

  private static Thread thread(Runnable r, String name) {
    Thread t = new Thread(r, "mantis-" + name);
    t.setDaemon(true);
    return t;
  }

  private Mantis(Builder b) {
    url = b.url;
    key = b.key;
    branch = b.branch;
    timeout = b.timeout;
    tokens = b.token;
    try {
      URI u = URI.create(url);
      if (u.getHost() == null
          || u.getUserInfo() != null
          || u.getQuery() != null
          || u.getFragment() != null
          || !Set.of("http", "https").contains(u.getScheme())
          || key.isBlank()
          || key.matches("(?s).*[^ -~].*")) throw new IllegalArgumentException();
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid project URL or key");
    }
    timer.setRemoveOnCancelPolicy(true);
    http =
        HttpClient.newBuilder()
            .connectTimeout(timeout)
            .followRedirects(HttpClient.Redirect.NEVER)
            .version(HttpClient.Version.HTTP_1_1)
            .build();
  }

  /** Session operations. */
  public Auth auth() {
    return auth;
  }

  /** Object storage operations. */
  public Storage storage() {
    return storage;
  }

  /** Video packaging and upload. */
  public Video video() {
    return video;
  }

  /** Decodes rows with a custom JSON decoder, including generated serializers. */
  public <T> Table<T> fromJson(String table, java.util.function.Function<String, T> decoder) {
    return new Table<>(this, table, e -> decoder.apply(JSON.toJson(e)));
  }

  /** Reads a serialized row for writing, omitting generated fields. */
  public static Map<String, Object> newRow(String json) {
    var fields = JSON.fromJson(json, MAP);
    fields.remove("id");
    fields.remove("createdAt");
    return fields;
  }

  /** Queries a table as dictionaries. */
  public Table<Map<String, @Nullable Object>> from(String table) {
    return new Table<>(this, table, e -> JSON.fromJson(e, MAP));
  }

  /** Decodes each row as a record or class. */
  public <T> Table<T> from(String table, Class<T> type) {
    return new Table<>(this, table, e -> JSON.fromJson(e, type));
  }

  /** Issues an authenticated request relative to the project URL. */
  public <T> T request(String method, String path, @Nullable Object body, Class<T> type) {
    return await(requestAsync(method, path, body, type));
  }

  /** Asynchronous raw request. Cancel the future to interrupt transport. */
  public <T> CompletableFuture<T> requestAsync(
      String method, String path, @Nullable Object body, Class<T> type) {
    return async(() -> JSON.fromJson(send(method, path, body), type));
  }

  String token() throws Exception {
    return token(System.nanoTime() + timeout.toNanos());
  }

  String token(long deadlineNanos) throws Exception {
    if (tokens == null) return Objects.toString(auth.getToken(), "");
    long remaining = deadlineNanos - System.nanoTime();
    if (remaining <= 0) throw new TimeoutException("Request timed out");
    CompletableFuture<String> f = tokens.get().toCompletableFuture();
    try {
      return Objects.toString(f.get(remaining, TimeUnit.NANOSECONDS), "");
    } finally {
      if (!f.isDone()) f.cancel(true);
    }
  }

  String clean(String s, String token) {
    String result = s.replace(key, "[redacted]").replaceAll("(?i)https?://\\S+", "[link]");
    String stored = auth.getToken();
    if (stored != null && !stored.isEmpty()) result = result.replace(stored, "[redacted]");
    return token.isEmpty() ? result : result.replace(token, "[redacted]");
  }

  JsonElement cleanJson(@Nullable JsonElement el, String token) {
    if (el == null || el.isJsonNull()) return JsonNull.INSTANCE;
    if (el.isJsonPrimitive()) {
      JsonPrimitive p = el.getAsJsonPrimitive();
      return p.isString() ? new JsonPrimitive(clean(p.getAsString(), token)) : p;
    }
    if (el.isJsonArray()) {
      JsonArray out = new JsonArray();
      for (JsonElement item : el.getAsJsonArray()) out.add(cleanJson(item, token));
      return out;
    }
    JsonObject out = new JsonObject();
    for (var entry : el.getAsJsonObject().entrySet())
      out.add(clean(entry.getKey(), token), cleanJson(entry.getValue(), token));
    return out;
  }

  MantisException failure(Throwable cause, String token) {
    while ((cause instanceof ExecutionException || cause instanceof CompletionException)
        && cause.getCause() != null) cause = cause.getCause();
    if (cause instanceof MantisException m) return m;
    String message = Objects.toString(cause.getMessage(), cause.getClass().getSimpleName());
    String safe = clean(message, token);
    Throwable kept = cause;
    for (Throwable t = cause; t != null; t = t.getCause()) {
      String raw = Objects.toString(t.getMessage(), "");
      if (!raw.equals(clean(raw, token))) {
        kept = new java.io.IOException(safe);
        break;
      }
    }
    return new MantisException("Mantis transport or decoding failed: " + safe, kept);
  }

  MantisException problem(JsonObject o, int status, String token) {
    List<String> reasons = new ArrayList<>();
    if (o.has("reasons") && o.get("reasons").isJsonArray())
      for (JsonElement reason : o.getAsJsonArray("reasons"))
        reasons.add(clean(reason.getAsString(), token));
    return new MantisException(
        status, clean(text(o, "detail", "Mantis answered " + status + "."), token), reasons);
  }

  JsonElement send(String method, String path, @Nullable Object body) throws Exception {
    if (!path.startsWith("/")) throw new IllegalArgumentException("Expected a relative API path");
    long deadlineNanos = System.nanoTime() + timeout.toNanos();
    String token = "";
    try {
      token = token(deadlineNanos);
      long remaining = deadlineNanos - System.nanoTime();
      if (remaining <= 0) throw new TimeoutException("Request timed out");
      var b =
          HttpRequest.newBuilder(URI.create(url + path))
              .timeout(Duration.ofNanos(remaining))
              .header("Authorization", "Bearer " + key);
      if (!branch.isEmpty()) b.header("Mantis-Branch", branch);
      if (!token.isEmpty()) b.header("Mantis-User-Token", token);
      if (body != null) b.header("Content-Type", "application/json");
      var req =
          b.method(
                  method,
                  body == null
                      ? HttpRequest.BodyPublishers.noBody()
                      : HttpRequest.BodyPublishers.ofString(JSON.toJson(body)))
              .build();
      var exchange =
          http.sendAsync(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      HttpResponse<String> response;
      try {
        remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
          exchange.cancel(true);
          throw new TimeoutException("Request timed out");
        }
        response = exchange.get(remaining, TimeUnit.NANOSECONDS);
      } catch (TimeoutException e) {
        exchange.cancel(true);
        throw e;
      } catch (InterruptedException e) {
        exchange.cancel(true);
        Thread.currentThread().interrupt();
        throw e;
      }
      int status = response.statusCode();
      if (status < 200 || status >= 300) {
        JsonObject errors = new JsonObject();
        try {
          JsonElement payload = JSON.fromJson(response.body(), JsonElement.class);
          if (payload != null
              && payload.isJsonObject()
              && payload.getAsJsonObject().has("errors")
              && payload.getAsJsonObject().get("errors").isJsonObject())
            errors = payload.getAsJsonObject().getAsJsonObject("errors");
        } catch (JsonParseException invalid) {
          throw new MantisException(status, "Mantis answered " + status + ".", List.of());
        }
        throw problem(errors, status, token);
      }
      if (status == 204) return JsonNull.INSTANCE;
      if (response.body().isBlank()) throw new JsonParseException("Missing response body");
      JsonElement result = JSON.fromJson(response.body(), JsonElement.class);
      if (status == 202 && result.isJsonObject() && result.getAsJsonObject().has("change")) {
        var o = result.getAsJsonObject();
        JsonElement cleanedChange = cleanJson(o.get("change"), token);
        throw new MantisHeldException(
            clean(text(o, "detail", "This write is held for approval on main."), token),
            JSON.fromJson(cleanedChange, MantisHeldException.Change.class),
            JSON.toJson(cleanedChange));
      }
      return result;
    } catch (Exception e) {
      throw failure(e, token);
    }
  }

  JsonObject post(String path, Object body) throws Exception {
    return send("POST", path, body).getAsJsonObject();
  }

  <T> CompletableFuture<T> async(Callable<T> action) {
    var f = new CompletableFuture<T>();
    pending.add(f);
    if (closed) {
      pending.remove(f);
      throw new IllegalStateException("Client closed");
    }
    Object gate = new Object();
    var completedByTask = new AtomicBoolean();
    var taskDone = new AtomicBoolean();
    var taskRef = new AtomicReference<@Nullable Future<?>>();
    f.whenComplete((v, e) -> {
      pending.remove(f);
      synchronized (gate) {
        if (!completedByTask.get() && !taskDone.get()) {
          Future<?> t = taskRef.get();
          if (t != null) t.cancel(true);
        }
      }
    });
    try {
      Future<?> task =
          workers.submit(() -> {
            try {
              T value = action.call();
              synchronized (gate) {
                completedByTask.set(true);
              }
              f.complete(value);
            } catch (Throwable e) {
              synchronized (gate) {
                completedByTask.set(true);
              }
              f.completeExceptionally(failure(e, ""));
            } finally {
              synchronized (gate) {
                taskDone.set(true);
              }
              Thread.interrupted();
            }
          });
      synchronized (gate) {
        taskRef.set(task);
        if (f.isDone() && !completedByTask.get() && !taskDone.get()) task.cancel(true);
      }
      return f;
    } catch (RejectedExecutionException e) {
      pending.remove(f);
      throw e;
    }
  }

  static <T> T await(CompletableFuture<T> f) {
    try {
      return f.get();
    } catch (InterruptedException e) {
      f.cancel(true);
      Thread.currentThread().interrupt();
      throw new MantisException("Interrupted", e);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof RuntimeException r) throw r;
      throw new MantisException("Request failed", e.getCause());
    }
  }

  /** Cancels outstanding calls and closes all live channels. */
  @Override
  public void close() {
    closed = true;
    live.close();
    pending.forEach(f -> f.cancel(true));
    timer.shutdownNow();
    workers.shutdownNow();
    if (http instanceof AutoCloseable resource)
      try {
        resource.close();
      } catch (Exception e) {
        throw failure(e, "");
      }
  }
}
