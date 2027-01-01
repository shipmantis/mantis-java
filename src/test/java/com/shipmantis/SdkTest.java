package com.shipmantis;

import static com.shipmantis.Wire.JSON;
import static org.junit.jupiter.api.Assertions.*;

import com.google.gson.*;
import com.sun.net.httpserver.*;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class SdkTest {
  static final String KEY = "test-project-credential", TOKEN = "test-session-credential";
  HttpServer server;
  String url;
  Mantis client;
  List<String> bodies = new CopyOnWriteArrayList<>();
  List<String> paths = new CopyOnWriteArrayList<>();
  volatile Function<HttpExchange, String> reply = x -> "{}";
  volatile int status;

  @BeforeEach
  void start() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    url = "http://127.0.0.1:" + server.getAddress().getPort();
    server.createContext(
        "/",
        x -> {
          try (x) {
            paths.add(x.getRequestURI().toString());
            if (!x.getRequestMethod().equals("PUT"))
              bodies.add(new String(x.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            String value = reply.apply(x);
            if (value == null) return;
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            x.sendResponseHeaders(status == 0 ? 200 : status, bytes.length);
            x.getResponseBody().write(bytes);
          }
        });
    server.start();
    client = Mantis.builder(url, KEY).branch("preview").build();
  }

  @AfterEach
  void stop() {
    client.close();
    server.stop(0);
  }

  @Test
  void quickstart() {
    reply = x -> "{\"rows\":[{\"title\":\"A first task\"}]}";
    assertEquals("A first task", com.shipmantis.examples.Quickstart.run(url, KEY));
  }

  @Test
  void secrets() {
    client.auth().setToken(TOKEN);
    status = 403;
    reply =
        x ->
            JSON.toJson(
                Map.of("errors", Map.of("detail", KEY + TOKEN, "reasons", List.of(TOKEN, KEY))));
    var e =
        assertThrows(MantisException.class, () -> client.request("GET", "/x", null, Object.class));
    assertEquals(403, e.status());
    assertEquals(2, e.reasons().size());
    for (String raw : List.of(KEY, TOKEN))
      assertFalse((client.toString() + paths + e + e.reasons()).contains(raw));
  }

  @Test
  void noReplay() {
    reply = x -> null;
    assertNotNull(
        assertThrows(MantisException.class, () -> client.from("a").insert(Map.of())).getCause());
    assertEquals(1, paths.size());
  }

  record Row(String id, String createdAt, long n, double[] vector) {}

  @Test
  void exactRows() {
    reply =
        x ->
            "{\"rows\":[{\"id\":\"r\",\"n\":9007199254740993,\"data\":{\"n\":9007199254740993.125},\"vector\":\"[1,0]\"}]}";
    var row = client.from("a").select(new Query()).get(0);
    assertEquals("9007199254740993", row.get("n").toString());
    assertEquals("{n=9007199254740993.125}", row.get("data").toString());
    Row typed = client.from("a", Row.class).select(new Query()).get(0);
    assertArrayEquals(new double[] {1, 0}, typed.vector());
    client.from("a").insert(typed);
    assertFalse(bodies.get(2).contains("\"id\""));
    assertFalse(bodies.get(2).contains("createdAt"));
    assertTrue(bodies.get(2).contains("[1.0,0.0]"));
  }

  @Test
  void nullAndMissing() {
    reply = x -> "{\"rows\":[]}";
    client
        .from("a")
        .update(Collections.singletonMap("value", null), new Query().where("n", "ne", null));
    var q = JsonParser.parseString(bodies.get(0)).getAsJsonObject();
    assertEquals("{\"value\":null}", q.get("set").toString());
    assertEquals("{\"n\":{\"ne\":null}}", q.get("where").toString());
  }

  @Test
  void auth() {
    reply = x -> "{\"user\":{\"id\":\"a\"},\"token\":\"session\"}";
    List<String> events = new ArrayList<>();
    var sub = client.auth().onAuthChange(u -> events.add(u == null ? "out" : u.id()));
    client.auth().signIn("test", "pw");
    assertEquals("session", client.auth().getToken());
    status = 401;
    assertThrows(MantisException.class, client.auth()::signOut);
    sub.close();
    client.auth().setToken(null);
    assertNull(client.auth().getToken());
    assertEquals(List.of("a", "out"), events);
  }

  @Test
  void streaming(@TempDir Path dir) throws Exception {
    Path file = dir.resolve("large");
    long size = 300L << 20;
    try (var out = new RandomAccessFile(file.toFile(), "rw")) {
      out.setLength(size);
    }
    AtomicLong received = new AtomicLong();
    reply =
        x -> {
          if (x.getRequestMethod().equals("PUT")) {
            if (x.getRequestHeaders().containsKey("Authorization")
                || x.getRequestHeaders().containsKey("Mantis-User-Token")) return null;
            try {
              received.addAndGet(x.getRequestBody().transferTo(OutputStream.nullOutputStream()));
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            }
            x.getResponseHeaders().add("etag", "part");
            return "{}";
          }
          if (x.getRequestURI().getPath().endsWith("complete"))
            return "{\"file\":{\"path\":\"a\"}}";
          return JSON.toJson(
              Map.of(
                  "uploadId",
                  "u",
                  "partSize",
                  size / 2,
                  "parts",
                  List.of(
                      Map.of("number", 1, "url", url + "/p1"),
                      Map.of("number", 2, "url", url + "/p2"))));
        };
    client.auth().setToken(TOKEN);
    assertEquals("a", client.storage().upload("a", file, "application/octet-stream").path());
    assertEquals(size, received.get());
  }

  @Test
  void retainedBatch() {
    try (var a = new Analytics(url, KEY, "id", 20, Duration.ZERO)) {
      status = 503;
      a.capture("first", Map.of());
      assertThrows(MantisException.class, a::flush);
      a.capture("second", Map.of());
      status = 200;
      a.flush();
      assertEquals(List.of("first", "second"), events(1));
    }
  }

  List<String> events(int i) {
    return JsonParser.parseString(bodies.get(i))
        .getAsJsonObject()
        .getAsJsonArray("batch")
        .asList()
        .stream()
        .map(e -> e.getAsJsonObject().get("event").getAsString())
        .toList();
  }

  @Test
  void permanentDrop() {
    reply =
        x -> {
          status = bodies.get(bodies.size() - 1).contains("\"event\":\"bad\"") ? 422 : 200;
          return "{}";
        };
    try (var a = new Analytics(url, KEY, "id", 20, Duration.ZERO)) {
      List<Analytics.Drop> drops = new ArrayList<>();
      a.onDrop(drops::add);
      for (String e : List.of("one", "bad", "three")) a.capture(e, Map.of());
      a.flush();
      assertEquals(List.of(new Analytics.Drop(422, "bad")), drops);
      assertEquals(List.of("one"), events(1));
      assertEquals(List.of("three"), events(4));
    }
  }

  @Test
  void queueLimit() throws Exception {
    CountDownLatch start = new CountDownLatch(1), release = new CountDownLatch(1);
    reply =
        x -> {
          start.countDown();
          try {
            release.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            throw new AssertionError(e);
          }
          return "{}";
        };
    try (var a = new Analytics(url, KEY, "id", 500, Duration.ZERO)) {
      for (int i = 0; i < 500; i++) a.capture("" + i, Map.of());
      assertTrue(start.await(3, TimeUnit.SECONDS));
      for (int i = 500; i < 1502; i++) a.capture("" + i, Map.of());
      release.countDown();
      a.flush();
      assertEquals(3, bodies.size());
      assertEquals("502", events(1).get(0));
      assertEquals("1501", events(2).get(499));
    }
  }

  private JsonElement fixture(String name) throws IOException {
    try (var in = getClass().getResourceAsStream("/" + name + ".json")) {
      return JsonParser.parseString(new String(in.readAllBytes(), StandardCharsets.UTF_8));
    }
  }

  @Test
  void schema() throws Exception {
    var table =
        new Schema.Definition()
            .column("title", Schema.column("text"))
            .column("n", Schema.column("integer"))
            .column("score", Schema.column("number"))
            .column("active", Schema.column("boolean").defaultValue(false))
            .column("created", Schema.column("timestamp").defaultValue("now"))
            .column("uid", Schema.column("uuid").defaultValue("random"))
            .column("meta", Schema.column("json").optional().defaultValue(null))
            .column("v", Schema.vector(3))
            .index("title", "n")
            .vectorIndex("v", "cosine")
            .rule("read", Map.of("any", List.of(Map.of("public", true), Map.of("role", "editor"))))
            .rule("insert", Map.of("signedIn", true))
            .rule(
                "update",
                Map.of(
                    "all",
                    List.of(Map.of("owner", "uid"), Map.of("where", Map.of("active", true)))));
    var schema =
        new Schema()
            .table("items", table)
            .auth(Map.of("builtin", true, "providers", List.of("password")))
            .folder(
                "files",
                Map.of(
                    "maxBytes",
                    32,
                    "types",
                    List.of("image/png"),
                    "rules",
                    Map.of("read", Map.of("public", true), "delete", Map.of("owner", true))))
            .guardrails(Map.of("maxRowsPerWrite", 4, "blockUnfilteredDelete", false))
            .webhook(
                "change",
                Map.of(
                    "table",
                    "items",
                    "events",
                    List.of("insert"),
                    "url",
                    "https://example.invalid"))
            .cron("daily", Map.of("schedule", "@daily", "url", "https://example.invalid"));
    assertEquals(fixture("schema"), JsonParser.parseString(schema.toJson()));
  }

  @Test
  void video() throws Exception {
    var s = new Video.Source(1080, 1920, 4, true);
    assertEquals(
        fixture("video"),
        JSON.toJsonTree(
            List.of(Video.transcodeArgs("in a", "out", s), Video.posterArgs("in a", "out", s))));
  }

  @Test
  void stalledBodyAndSharedDeadline() throws Exception {
    try (var raw = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
      var closedByClient = new CountDownLatch(1);
      var acceptThread =
          new Thread(() -> {
            try (var sock = raw.accept()) {
              sock.setSoTimeout(3000);
              var in = sock.getInputStream();
              var head = new StringBuilder();
              while (!head.toString().endsWith("\r\n\r\n")) {
                int b = in.read();
                if (b < 0) return;
                head.append((char) b);
              }
              sock.getOutputStream()
                  .write(
                      "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"partial\":1"
                          .getBytes(StandardCharsets.US_ASCII));
              sock.getOutputStream().flush();
              try {
                while (in.read() >= 0) {}
              } catch (IOException expected) {
              }
              closedByClient.countDown();
            } catch (IOException ignored) {
            }
          });
      acceptThread.setDaemon(true);
      acceptThread.start();
      try (var shortClient =
          Mantis.builder("http://127.0.0.1:" + raw.getLocalPort(), KEY)
              .timeout(Duration.ofMillis(200))
              .build()) {
        var future = shortClient.requestAsync("GET", "/stall", null, Object.class);
        var e = assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
        assertInstanceOf(MantisException.class, e.getCause());
        Throwable cause = e.getCause().getCause();
        assertTrue(
            cause instanceof TimeoutException
                || cause instanceof java.net.http.HttpTimeoutException,
            "Expected timeout cause, got " + cause);
        assertTrue(closedByClient.await(2, TimeUnit.SECONDS));
      }
    }

    reply =
        x -> {
          try {
            Thread.sleep(180);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return "{}";
        };
    try (var shared =
        Mantis.builder(url, KEY)
            .timeout(Duration.ofMillis(250))
            .userToken(() ->
                CompletableFuture.supplyAsync(() -> {
                  try {
                    Thread.sleep(180);
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                  return "tok";
                }))
            .build()) {
      var e =
          assertThrows(
              MantisException.class, () -> shared.request("GET", "/slow", null, Object.class));
      Throwable cause = e.getCause();
      assertTrue(
          cause instanceof TimeoutException || cause instanceof java.net.http.HttpTimeoutException,
          "Expected timeout cause, got " + cause);
    }
  }

  @Test
  void externalFutureCompletionInterruptsAndKeepsWorkerClean() throws Exception {
    var started1 = new CountDownLatch(1);
    var interrupted1 = new CountDownLatch(1);
    var f1 =
        client
            .async(() -> {
              started1.countDown();
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                interrupted1.countDown();
                throw e;
              }
              return "never";
            })
            .orTimeout(80, TimeUnit.MILLISECONDS);
    assertTrue(started1.await(2, TimeUnit.SECONDS));
    assertThrows(ExecutionException.class, () -> f1.get(2, TimeUnit.SECONDS));
    assertTrue(interrupted1.await(2, TimeUnit.SECONDS));

    var started2 = new CountDownLatch(1);
    var interrupted2 = new CountDownLatch(1);
    var f2 =
        client
            .async(() -> {
              started2.countDown();
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                interrupted2.countDown();
                throw e;
              }
              return "never";
            })
            .completeOnTimeout("fallback", 80, TimeUnit.MILLISECONDS);
    assertTrue(started2.await(2, TimeUnit.SECONDS));
    assertEquals("fallback", f2.get(2, TimeUnit.SECONDS));
    assertTrue(interrupted2.await(2, TimeUnit.SECONDS));

    var dirty = new AtomicBoolean();
    for (int i = 0; i < 20; i++) {
      client
          .async(() -> {
            if (Thread.currentThread().isInterrupted()) dirty.set(true);
            return "ok";
          })
          .get(2, TimeUnit.SECONDS);
    }
    assertFalse(dirty.get());
  }

  record EventRow(UUID id, Instant createdAt, @Nullable Instant updatedAt, String title) {}

  @Test
  void instantAndUuidRoundTripInRowsAndFilters() {
    var uid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    var ts = java.time.Instant.parse("2027-01-01T09:30:00Z");
    reply =
        x ->
            "{\"rows\":[{\"id\":\""
                + uid
                + "\",\"createdAt\":\"2027-01-01T12:30:00+03:00\",\"updatedAt\":null,\"title\":\"hi\",\"extraCol\":123}]}";
    var row =
        client
            .from("events", EventRow.class)
            .select(new Query().where("createdAt", "gte", ts).where("id", uid))
            .get(0);
    assertEquals(uid, row.id());
    assertEquals(ts, row.createdAt());
    assertNull(row.updatedAt());
    assertTrue(bodies.get(0).contains("\"2027-01-01T09:30:00Z\""), bodies.get(0));
    assertTrue(bodies.get(0).contains(uid.toString()), bodies.get(0));
    client.from("events", EventRow.class).insert(new EventRow(uid, ts, ts, "hi"));
    assertTrue(bodies.get(1).contains("\"updatedAt\":\"2027-01-01T09:30:00Z\""), bodies.get(1));
  }

  @Test
  void heldExceptionKeepsCompleteCleanedChangeAndIsSerializable() throws Exception {
    client.auth().setToken(TOKEN);
    status = 202;
    reply =
        x ->
            "{\"detail\":\"Held "
                + KEY
                + "\",\"change\":{\"id\":\"c1\",\"kind\":\"write\",\"status\":\"pending\",\"origin\":\"https://internal.invalid/x\",\"createdAt\":\"2027-01-01T00:00:00Z\",\"exact\":9007199254740993,\"writeOp\":{\"table\":\"guarded\",\"op\":\"delete\",\"affectedRows\":1,\"unfiltered\":true,\"reason\":\"unfiltered_delete\",\"detail\":\"bad "
                + TOKEN
                + "\",\"query\":{\"op\":\"delete\",\"table\":\"guarded\",\"where\":{\"n\":9007199254740993.125}}}}}";
    var held =
        assertThrows(MantisHeldException.class, () -> client.from("guarded").delete(new Query()));
    assertEquals("c1", held.change().id());
    assertFalse(held.toString().contains(KEY));
    assertFalse(held.change().origin().contains("internal.invalid"));
    assertFalse(held.change().writeOp().detail().contains(TOKEN));

    var raw = held.rawChange();
    assertEquals("9007199254740993", raw.get("exact").toString());
    assertEquals("[link]", raw.get("origin"));
    @SuppressWarnings("unchecked")
    var writeOp = (Map<String, Object>) raw.get("writeOp");
    assertFalse(writeOp.get("detail").toString().contains(TOKEN));
    @SuppressWarnings("unchecked")
    var query = (Map<String, Object>) writeOp.get("query");
    assertEquals("delete", query.get("op"));
    @SuppressWarnings("unchecked")
    var where = (Map<String, Object>) query.get("where");
    assertEquals("9007199254740993.125", where.get("n").toString());

    var bytes = new ByteArrayOutputStream();
    try (var out = new ObjectOutputStream(bytes)) {
      out.writeObject(held);
    }
    MantisHeldException restored;
    try (var in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      restored = (MantisHeldException) in.readObject();
    }
    assertEquals(held.change(), restored.change());
    assertEquals(held.rawChange(), restored.rawChange());
  }

  @Test
  void shortOverloadsForSignUpAndStorageUploads(@TempDir Path dir) throws Exception {
    reply =
        x ->
            "{\"user\":{\"id\":\"u1\",\"email\":\"a@b.test\"},\"token\":\"t1\",\"expiresAt\":\"2027-02-01T00:00:00Z\"}";
    var session = client.auth().signUp("a@b.test", "secretpass");
    assertEquals("u1", session.user().id());
    assertEquals("t1", client.auth().getToken());

    Path file = dir.resolve("bin.dat");
    Files.write(file, new byte[] {1, 2, 3});
    List<String> contentTypes = new CopyOnWriteArrayList<>();
    reply =
        x -> {
          if (x.getRequestMethod().equals("PUT")) {
            x.getResponseHeaders().add("etag", "\"e\"");
            return "{}";
          }
          if (x.getRequestURI().getPath().endsWith("uploads")) {
            contentTypes.add(
                JsonParser.parseString(bodies.get(bodies.size() - 1))
                    .getAsJsonObject()
                    .get("contentType")
                    .getAsString());
            return JSON.toJson(
                Map.of(
                    "uploadId",
                    "u",
                    "partSize",
                    1024,
                    "parts",
                    List.of(Map.of("number", 1, "url", url + "/put"))));
          }
          return "{\"file\":{\"path\":\"f\",\"contentType\":\"application/octet-stream\"}}";
        };
    client.storage().upload("f1", file);
    client.storage().upload("f2", new byte[] {1, 2, 3});
    client.storage().upload("f3", new ByteArrayInputStream(new byte[] {1, 2, 3}), 3);
    assertEquals(
        List.of("application/octet-stream", "application/octet-stream", "application/octet-stream"),
        contentTypes);
  }

  @Test
  void analyticsLogsWarningsNotifiesDeliveryErrorsAndIsolatesThrowingListeners() throws Exception {
    var jul = java.util.logging.Logger.getLogger("com.shipmantis");
    var logs = new CopyOnWriteArrayList<java.util.logging.LogRecord>();
    var handler =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord record) {
            logs.add(record);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    jul.addHandler(handler);
    try {
      reply =
          x -> {
            status = bodies.get(bodies.size() - 1).contains("bad-evt") ? 422 : 200;
            return "{}";
          };
      try (var a = new Analytics(url, KEY, "id", 20, Duration.ZERO)) {
        a.capture("bad-evt", Map.of("secret", "prop-value-secret"));
        a.flush();
        String dropLog =
            logs.stream()
                .filter(r -> r.getLevel().equals(java.util.logging.Level.WARNING))
                .map(r ->
                    r.getParameters() == null
                        ? r.getMessage()
                        : java.text.MessageFormat.format(r.getMessage(), r.getParameters()))
                .filter(m -> m.contains("bad-evt") && m.contains("422"))
                .findFirst()
                .orElse(null);
        assertNotNull(dropLog, "Expected WARNING log for dropped event, logs=" + logs.size());
        assertFalse(dropLog.contains(KEY));
        assertFalse(dropLog.contains("prop-value-secret"));

        bodies.clear();
        a.onDrop(d -> {
          throw new RuntimeException("drop-listener-boom");
        });
        for (String e : List.of("one", "bad-evt", "three")) a.capture(e, Map.of());
        assertDoesNotThrow(a::flush);
        assertTrue(bodies.stream().anyMatch(b -> b.contains("\"one\"")));
        assertTrue(bodies.stream().anyMatch(b -> b.contains("\"three\"")));
      }

      logs.clear();
      bodies.clear();
      var delivered = new CountDownLatch(1);
      var failAuto = new AtomicBoolean(true);
      reply =
          x -> {
            if (failAuto.get()) {
              status = 503;
              return "{}";
            }
            status = 200;
            delivered.countDown();
            return "{}";
          };
      var errors = new LinkedBlockingQueue<MantisException>();
      try (var a = new Analytics(url, KEY, "id", 1, Duration.ZERO)) {
        a.onDeliveryError(err -> {
          throw new RuntimeException("err-listener-boom");
        });
        a.onDeliveryError(errors::add);
        a.capture("auto-evt", Map.of("secret", "prop-value-secret"));
        var err = errors.poll(3, TimeUnit.SECONDS);
        assertNotNull(err);
        assertEquals(503, err.status());
        String autoLog =
            logs.stream()
                .filter(r -> r.getLevel().equals(java.util.logging.Level.WARNING))
                .map(r ->
                    r.getParameters() == null
                        ? r.getMessage()
                        : java.text.MessageFormat.format(r.getMessage(), r.getParameters()))
                .filter(m -> m.contains("503"))
                .findFirst()
                .orElse(null);
        assertNotNull(autoLog, "Expected WARNING log for failed automatic delivery");
        assertFalse(autoLog.contains(KEY));
        assertFalse(autoLog.contains("prop-value-secret"));

        failAuto.set(false);
        a.capture("auto-evt-2", Map.of());
        assertTrue(delivered.await(3, TimeUnit.SECONDS));
        a.flush();
        assertTrue(bodies.stream().anyMatch(b -> b.contains("\"auto-evt\"")));
        assertTrue(bodies.stream().anyMatch(b -> b.contains("\"auto-evt-2\"")));
      }
    } finally {
      jul.removeHandler(handler);
    }
  }

  @Test
  void captureExceptionOmitsColnoAndUnknownLinenoAndCleansFullStackTrace() {
    var cause = new IOException("cause " + KEY + " https://secret.invalid/a");
    var outer = new IllegalStateException("outer " + KEY, cause);
    outer.setStackTrace(
        new StackTraceElement[] {
          new StackTraceElement("com.app.Demo", "run", "Demo.java", 42),
          new StackTraceElement("com.app.Demo", "nativeOp", "Demo.java", -2)
        });
    try (var a = new Analytics(url, KEY, "id", 20, Duration.ZERO)) {
      a.captureException(outer, Map.of("extra", "ok"), null);
      a.flush();
    }
    var props =
        JsonParser.parseString(bodies.get(0))
            .getAsJsonObject()
            .getAsJsonArray("batch")
            .get(0)
            .getAsJsonObject()
            .getAsJsonObject("properties");
    var frames = props.getAsJsonArray("$exception_frames");
    var f0 = frames.get(0).getAsJsonObject();
    var f1 = frames.get(1).getAsJsonObject();
    assertFalse(f0.has("colno"), f0.toString());
    assertEquals(42, f0.get("lineno").getAsInt());
    assertFalse(f1.has("colno"), f1.toString());
    assertFalse(f1.has("lineno"), f1.toString());
    String raw = props.get("$exception_stack_trace_raw").getAsString();
    assertTrue(raw.contains("IllegalStateException"), raw);
    assertTrue(raw.contains("Caused by: java.io.IOException"), raw);
    assertTrue(raw.contains("com.app.Demo.run(Demo.java:42)"), raw);
    assertTrue(raw.contains("[redacted]"), raw);
    assertTrue(raw.contains("[link]"), raw);
    assertFalse(raw.contains(KEY), raw);
    assertFalse(raw.contains("https://secret.invalid"), raw);
  }

  @Test
  void sizeTriggeredSendOnlySendsFullBatches() throws Exception {
    var firstStarted = new CountDownLatch(1);
    var releaseFirst = new CountDownLatch(1);
    var secondDone = new CountDownLatch(1);
    var fourthStarted = new CountDownLatch(1);
    var releaseFourth = new CountDownLatch(1);
    var reqCount = new AtomicInteger();
    reply =
        x -> {
          int n = reqCount.incrementAndGet();
          if (n == 1) {
            firstStarted.countDown();
            try {
              releaseFirst.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          } else if (n == 2) {
            secondDone.countDown();
          } else if (n == 4) {
            fourthStarted.countDown();
            try {
              releaseFourth.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
          return "{}";
        };
    try (var a = new Analytics(url, KEY, "id", 2, Duration.ZERO)) {
      a.capture("first", Map.of());
      a.capture("second", Map.of());
      assertTrue(firstStarted.await(3, TimeUnit.SECONDS));
      a.capture("third", Map.of());
      a.capture("fourth", Map.of());
      a.capture("fifth", Map.of());
      releaseFirst.countDown();
      assertTrue(secondDone.await(3, TimeUnit.SECONDS));
      Thread.sleep(150);
      assertEquals(2, bodies.size(), "Partial batch should stay queued until flush");
      assertEquals(List.of("first", "second"), events(0));
      assertEquals(List.of("third", "fourth"), events(1));
      a.flush();
      assertEquals(3, bodies.size());
      assertEquals(List.of("fifth"), events(2));

      a.capture("sixth", Map.of());
      a.capture("seventh", Map.of());
      assertTrue(fourthStarted.await(3, TimeUnit.SECONDS));
      a.capture("eighth", Map.of());
      releaseFourth.countDown();
      Thread.sleep(150);
      assertEquals(4, bodies.size(), "Single event arriving during send must not ship with it");
      assertEquals(List.of("sixth", "seventh"), events(3));
      a.shutdown();
      assertEquals(5, bodies.size());
      assertEquals(List.of("eighth"), events(4));
    }
  }

  @Test
  void analyticsCallbacksAndLogHandlerNeverRunUnderLock() throws Exception {
    var jul = java.util.logging.Logger.getLogger("com.shipmantis");
    var errors = new CopyOnWriteArrayList<Throwable>();
    var dropLogSeen = new CountDownLatch(1);
    var dropCallbackSeen = new CountDownLatch(1);
    var errLogSeen = new CountDownLatch(1);
    var errCallbackSeen = new CountDownLatch(1);
    var analyticsRef = new AtomicReference<Analytics>();
    var handler =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord record) {
            Analytics a = analyticsRef.get();
            if (a == null || !record.getLevel().equals(java.util.logging.Level.WARNING)) return;
            String msg =
                record.getParameters() == null
                    ? record.getMessage()
                    : java.text.MessageFormat.format(record.getMessage(), record.getParameters());
            if (msg.contains("bad-lock") || msg.contains("503")) {
              try {
                assertFalse(Thread.holdsLock(a), "Analytics monitor held in log handler");
                CompletableFuture.runAsync(
                        () -> {
                          a.distinctId();
                          a.flush();
                        })
                    .get(1, TimeUnit.SECONDS);
              } catch (Throwable t) {
                errors.add(t);
              }
              if (msg.contains("bad-lock")) dropLogSeen.countDown();
              if (msg.contains("503")) errLogSeen.countDown();
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    jul.addHandler(handler);
    try {
      var failAutoOnce = new AtomicBoolean(true);
      reply =
          x -> {
            String body = bodies.get(bodies.size() - 1);
            if (body.contains("\"event\":\"bad-lock\"")) {
              status = 422;
            } else if (body.contains("\"event\":\"auto-lock\"")
                && failAutoOnce.compareAndSet(true, false)) {
              status = 503;
            } else {
              status = 200;
            }
            return "{}";
          };
      try (var a = new Analytics(url, KEY, "id", 1, Duration.ZERO)) {
        analyticsRef.set(a);
        a.onDrop(d -> {
          try {
            assertFalse(Thread.holdsLock(a), "Analytics monitor held in onDrop");
            CompletableFuture.runAsync(
                    () -> {
                      a.distinctId();
                      a.flush();
                    })
                .get(1, TimeUnit.SECONDS);
          } catch (Throwable t) {
            errors.add(t);
          } finally {
            dropCallbackSeen.countDown();
          }
        });
        a.onDeliveryError(err -> {
          try {
            assertFalse(Thread.holdsLock(a), "Analytics monitor held in onDeliveryError");
            CompletableFuture.runAsync(
                    () -> {
                      a.distinctId();
                      a.flush();
                    })
                .get(1, TimeUnit.SECONDS);
          } catch (Throwable t) {
            errors.add(t);
          } finally {
            errCallbackSeen.countDown();
          }
        });
        a.capture("bad-lock", Map.of());
        assertTrue(dropLogSeen.await(3, TimeUnit.SECONDS));
        assertTrue(dropCallbackSeen.await(3, TimeUnit.SECONDS));

        a.capture("auto-lock", Map.of());
        assertTrue(errLogSeen.await(3, TimeUnit.SECONDS));
        assertTrue(errCallbackSeen.await(3, TimeUnit.SECONDS));
      }
      assertTrue(errors.isEmpty(), "Lock held during callback/log: " + errors);
    } finally {
      jul.removeHandler(handler);
    }
  }
}
