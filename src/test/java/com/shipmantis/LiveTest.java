package com.shipmantis;

import static org.junit.jupiter.api.Assertions.*;

import com.google.gson.*;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;

@Timeout(15)
class LiveTest {
  private static String readHeaders(DataInputStream input) throws IOException {
    StringBuilder header = new StringBuilder();
    while (!header.toString().endsWith("\r\n\r\n")) header.append((char) input.readUnsignedByte());
    return header.toString();
  }

  private static JsonArray readFrame(DataInputStream input) throws IOException {
    assertEquals(129, input.readUnsignedByte());
    int n = input.readUnsignedByte() & 127;
    if (n == 126) n = input.readUnsignedShort();
    byte[] mask = input.readNBytes(4), payload = input.readNBytes(n);
    for (int i = 0; i < n; i++) payload[i] ^= mask[i % 4];
    return JsonParser.parseString(new String(payload, StandardCharsets.UTF_8)).getAsJsonArray();
  }

  private static void sendFrame(Socket socket, JsonArray frame) throws IOException {
    byte[] bytes = frame.toString().getBytes(StandardCharsets.UTF_8);
    var out = socket.getOutputStream();
    out.write(129);
    out.write(bytes.length);
    out.write(bytes);
    out.flush();
  }

  private static String upgrade(Socket socket, DataInputStream input) throws Exception {
    String header = readHeaders(input);
    String key =
        header
            .lines()
            .filter(s -> s.startsWith("Sec-WebSocket-Key:"))
            .findFirst()
            .orElseThrow()
            .split(": ")[1];
    String hash =
        Base64.getEncoder()
            .encodeToString(
                MessageDigest.getInstance("SHA-1")
                    .digest(
                        (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
                            .getBytes(StandardCharsets.US_ASCII)));
    socket
        .getOutputStream()
        .write(
            ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "
                    + hash
                    + "\r\nSec-WebSocket-Protocol: phoenix\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII));
    socket.getOutputStream().flush();
    return header;
  }

  private static JsonArray join(Socket socket) throws Exception {
    socket.setSoTimeout(3000);
    var input = new DataInputStream(socket.getInputStream());
    String header = upgrade(socket, input);
    assertFalse(header.contains("project-secret"));
    return readFrame(input);
  }

  private static void reply(Socket socket, JsonArray frame, int value) throws Exception {
    frame.set(3, new JsonPrimitive("phx_reply"));
    frame.set(
        4,
        JsonParser.parseString(
            "{\"status\":\"ok\",\"response\":{\"rows\":[{\"n\":" + value + "}]}}"));
    sendFrame(socket, frame);
  }

  @Test
  void reconnectAndStop() throws Exception {
    var calls = new AtomicInteger();
    var rows = new LinkedBlockingQueue<Integer>();
    try (var server = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"))) {
      var client =
          Mantis.builder("http://127.0.0.1:" + server.getLocalPort(), "project-secret")
              .userToken(() -> CompletableFuture.completedFuture("token" + calls.incrementAndGet()))
              .build();
      server.setSoTimeout(4000);
      try (client) {
        var subscription =
            client
                .from("items")
                .live(
                    new Query(),
                    list -> rows.add(((Number) list.get(0).get("n")).intValue()),
                    e -> rows.add(-1));
        for (int i = 1; i <= 2; i++)
          try (var socket = server.accept()) {
            var frame = join(socket);
            assertEquals(
                "token" + i, frame.get(4).getAsJsonObject().get("userToken").getAsString());
            reply(socket, frame, i);
            assertEquals(i, rows.poll(3, TimeUnit.SECONDS));
          }
        Thread.sleep(30);
        subscription.close();
        server.setSoTimeout(400);
        assertThrows(SocketTimeoutException.class, server::accept);
        assertTrue(client.timer.getQueue().isEmpty());
      }
      assertTrue(client.workers.awaitTermination(2, TimeUnit.SECONDS));
      assertTrue(client.timer.awaitTermination(2, TimeUnit.SECONDS));
    }
  }

  @Test
  void handshakeRefusalEndsWaitingSubscriptionsAndAllowsLaterDial() throws Exception {
    try (var server = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"))) {
      server.setSoTimeout(3000);
      try (var client =
          Mantis.builder("http://127.0.0.1:" + server.getLocalPort(), "project-secret").build()) {
        var errors1 = new LinkedBlockingQueue<MantisException>();
        var errors2 = new LinkedBlockingQueue<MantisException>();
        client.from("items").live(new Query(), r -> {}, errors1::add);
        client.from("items").live(new Query(), r -> {}, errors2::add);
        try (var sock = server.accept()) {
          sock.setSoTimeout(3000);
          readHeaders(new DataInputStream(sock.getInputStream()));
          sock.getOutputStream()
              .write(
                  "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n"
                      .getBytes(StandardCharsets.US_ASCII));
        }
        var e1 = errors1.poll(2, TimeUnit.SECONDS);
        var e2 = errors2.poll(2, TimeUnit.SECONDS);
        assertNotNull(e1);
        assertNotNull(e2);
        assertEquals(401, e1.status());
        assertEquals(401, e2.status());
        server.setSoTimeout(400);
        assertThrows(SocketTimeoutException.class, server::accept);

        server.setSoTimeout(3000);
        var errors3 = new LinkedBlockingQueue<MantisException>();
        client.from("items").live(new Query(), r -> {}, errors3::add);
        try (var sock = server.accept()) {
          sock.setSoTimeout(3000);
          readHeaders(new DataInputStream(sock.getInputStream()));
          sock.getOutputStream()
              .write(
                  "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"
                      .getBytes(StandardCharsets.US_ASCII));
        }
        var e3 = errors3.poll(2, TimeUnit.SECONDS);
        assertNotNull(e3);
        assertEquals(403, e3.status());
        server.setSoTimeout(400);
        assertThrows(SocketTimeoutException.class, server::accept);

        server.setSoTimeout(3000);
        var rows = new LinkedBlockingQueue<Integer>();
        var sub4 =
            client
                .from("items")
                .live(
                    new Query(),
                    list -> rows.add(((Number) list.get(0).get("n")).intValue()),
                    e -> rows.add(-1));
        try (var sock = server.accept()) {
          sock.setSoTimeout(3000);
          readHeaders(new DataInputStream(sock.getInputStream()));
          sock.getOutputStream()
              .write(
                  "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n"
                      .getBytes(StandardCharsets.US_ASCII));
        }
        try (var sock = server.accept()) {
          var frame = join(sock);
          reply(sock, frame, 42);
          assertEquals(42, rows.poll(3, TimeUnit.SECONDS));
          sub4.close();
        }
      }
    }
  }

  @Test
  void channelAttemptsResetAfterSuccessfulJoin() throws Exception {
    var rows = new LinkedBlockingQueue<Integer>();
    try (var server = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"))) {
      server.setSoTimeout(4000);
      try (var client =
          Mantis.builder("http://127.0.0.1:" + server.getLocalPort(), "project-secret").build()) {
        var sub =
            client
                .from("items")
                .live(
                    new Query(),
                    list -> rows.add(((Number) list.get(0).get("n")).intValue()),
                    e -> rows.add(-1));
        try (var sock = server.accept()) {
          sock.setSoTimeout(4000);
          var input = new DataInputStream(sock.getInputStream());
          upgrade(sock, input);
          for (int i = 0; i < 3; i++) {
            JsonArray frame;
            do {
              frame = readFrame(input);
            } while (!frame.get(3).getAsString().equals("phx_join"));
            var err = new JsonArray();
            err.add(frame.get(0));
            err.add(JsonNull.INSTANCE);
            err.add(frame.get(2));
            err.add("phx_error");
            err.add(new JsonObject());
            sendFrame(sock, err);
          }
          JsonArray joined;
          do {
            joined = readFrame(input);
          } while (!joined.get(3).getAsString().equals("phx_join"));
          reply(sock, joined, 7);
          assertEquals(7, rows.poll(3, TimeUnit.SECONDS));

          var err = new JsonArray();
          err.add(joined.get(0));
          err.add(JsonNull.INSTANCE);
          err.add(joined.get(2));
          err.add("phx_error");
          err.add(new JsonObject());
          long start = System.nanoTime();
          sendFrame(sock, err);
          JsonArray nextJoin;
          do {
            nextJoin = readFrame(input);
          } while (!nextJoin.get(3).getAsString().equals("phx_join"));
          long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
          assertTrue(elapsedMs < 450, "Expected reset rejoin backoff (<450ms), got " + elapsedMs);
          sub.close();
        }
      }
    }
  }

  @Test
  void standardBase64KeyWithoutPaddingAndParsedUrl() throws Exception {
    String key = "ab>cd";
    String expected =
        Base64.getEncoder().withoutPadding().encodeToString(key.getBytes(StandardCharsets.UTF_8));
    assertTrue(expected.contains("+") && !expected.contains("="));
    try (var server = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"))) {
      server.setSoTimeout(3000);
      try (var client =
          Mantis.builder("http://127.0.0.1:" + server.getLocalPort() + "/base", key).build()) {
        var sub = client.from("items").live(new Query(), r -> {}, e -> {});
        try (var sock = server.accept()) {
          sock.setSoTimeout(3000);
          var input = new DataInputStream(sock.getInputStream());
          String header = upgrade(sock, input);
          assertTrue(header.startsWith("GET /base/v1/live/websocket?vsn=2.0.0 "), header);
          String protocolLine =
              header
                  .lines()
                  .filter(s -> s.toLowerCase(Locale.ROOT).startsWith("sec-websocket-protocol:"))
                  .findFirst()
                  .orElseThrow();
          assertTrue(
              protocolLine.contains("base64url.bearer.phx." + expected),
              "Expected standard base64 without padding, got: " + protocolLine);
          sub.close();
        }
      }
    }
  }
}
