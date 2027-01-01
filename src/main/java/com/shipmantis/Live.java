package com.shipmantis;

import static com.shipmantis.Wire.*;

import com.google.gson.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

final class Live {
  private final Mantis client;
  private final Set<Channel> channels = new HashSet<>();
  private CompletableFuture<WebSocket> opening;
  private Listener openingListener;
  private WebSocket socket;
  private CompletableFuture<?> writes = CompletableFuture.completedFuture(null);
  private ScheduledFuture<?> heartbeat, retry;
  private String ping;
  private long sequence;
  private int failures;
  private boolean closed;

  Live(Mantis client) {
    this.client = client;
  }

  private String next() {
    return Long.toString(++sequence);
  }

  synchronized Subscription add(
      JsonObject query, Consumer<JsonObject> rows, Consumer<MantisException> error) {
    if (closed) throw new IllegalStateException("Client closed");
    var c = new Channel(query, rows, error);
    channels.add(c);
    if (socket != null) c.join();
    else if (opening == null && retry == null) connect();
    return c;
  }

  private static long delay(int failures) {
    return 100L << Math.min(6, failures);
  }

  private static @Nullable WebSocketHandshakeException handshakeException(Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause())
      if (t instanceof WebSocketHandshakeException h) return h;
    return null;
  }

  private MantisException handshakeError(WebSocketHandshakeException h, int status) {
    Object body = h.getResponse().body();
    if (body instanceof String text && !text.isBlank()) {
      try {
        JsonElement payload = JSON.fromJson(text, JsonElement.class);
        if (payload != null
            && payload.isJsonObject()
            && payload.getAsJsonObject().has("errors")
            && payload.getAsJsonObject().get("errors").isJsonObject())
          return client.problem(payload.getAsJsonObject().getAsJsonObject("errors"), status, "");
      } catch (JsonParseException ignored) {
      }
    }
    return new MantisException(status, "Mantis answered " + status + ".", List.of());
  }

  private void connect() {
    retry = null;
    URI base = URI.create(client.url);
    String scheme = base.getScheme().equalsIgnoreCase("https") ? "wss" : "ws";
    String basePath = base.getRawPath() == null ? "" : base.getRawPath().replaceFirst("/+$", "");
    String query =
        "vsn=2.0.0"
            + (client.branch.isEmpty()
                ? ""
                : "&branch=" + URLEncoder.encode(client.branch, StandardCharsets.UTF_8));
    URI uri =
        URI.create(
            scheme + "://" + base.getRawAuthority() + basePath + "/v1/live/websocket?" + query);
    String key =
        Base64.getEncoder()
            .withoutPadding()
            .encodeToString(client.key.getBytes(StandardCharsets.UTF_8));
    var listener = new Listener();
    var pending =
        client
            .http
            .newWebSocketBuilder()
            .connectTimeout(client.timeout)
            .subprotocols("phoenix", "base64url.bearer.phx." + key)
            .buildAsync(uri, listener);
    opening = pending;
    openingListener = listener;
    pending.whenComplete((ws, e) -> {
      synchronized (this) {
        if (opening != pending) {
          if (ws != null) ws.abort();
          return;
        }
        opening = null;
        openingListener = null;
        if (e != null) {
          var handshake = handshakeException(e);
          if (handshake != null) {
            int status = handshake.getResponse().statusCode();
            if (status == 401 || status == 403) {
              var err = handshakeError(handshake, status);
              failures = 0;
              for (Channel c : List.copyOf(channels)) c.fail(err);
              return;
            }
          }
          disconnect();
          return;
        }
        socket = ws;
        heartbeat = client.timer.scheduleAtFixedRate(() -> beat(ws), 30, 30, TimeUnit.SECONDS);
        for (Channel c : List.copyOf(channels)) c.join();
        ws.request(1);
      }
    });
  }

  private synchronized void beat(WebSocket ws) {
    if (socket != ws) return;
    if (ping != null) {
      disconnect();
      return;
    }
    ping = next();
    write(null, ping, "phoenix", "heartbeat", Map.of());
  }

  private void write(String ref, String id, String topic, String event, Object data) {
    WebSocket ws = socket;
    String frame = JSON.toJson(Arrays.asList(ref, id, topic, event, data));
    writes =
        writes
            .thenCompose(v -> ws.sendText(frame, true))
            .orTimeout(client.timeout.toMillis(), TimeUnit.MILLISECONDS);
    writes.whenComplete((v, e) -> {
      if (e != null) lost(ws);
    });
  }

  private synchronized void lost(WebSocket ws) {
    if (socket == ws) disconnect();
  }

  private void disconnect() {
    if (heartbeat != null) heartbeat.cancel(false);
    if (retry != null) retry.cancel(false);
    retry = null;
    ping = null;
    if (opening != null) {
      var old = opening;
      var oldListener = openingListener;
      opening = null;
      openingListener = null;
      if (oldListener != null && oldListener.opened != null) oldListener.opened.abort();
      old.cancel(true);
    }
    if (socket != null) {
      var old = socket;
      socket = null;
      if (channels.isEmpty() && !old.isOutputClosed()) {
        old.sendClose(WebSocket.NORMAL_CLOSURE, "")
            .orTimeout(1, TimeUnit.SECONDS)
            .whenComplete((v, e) -> old.abort());
      } else old.abort();
    }
    writes = CompletableFuture.completedFuture(null);
    for (Channel c : channels) c.clear();
    if (!channels.isEmpty())
      retry =
          client.timer.schedule(
              () -> {
                synchronized (this) {
                  if (!channels.isEmpty() && socket == null && opening == null) connect();
                }
              },
              delay(failures++),
              TimeUnit.MILLISECONDS);
  }

  synchronized void close() {
    closed = true;
    for (Channel c : List.copyOf(channels)) c.close();
    disconnect();
  }

  private final class Listener implements WebSocket.Listener {
    private final StringBuilder buffer = new StringBuilder();
    WebSocket opened;

    @Override
    public void onOpen(WebSocket ws) {
      synchronized (Live.this) {
        if (closed || openingListener != this) {
          ws.abort();
          return;
        }
        opened = ws;
      }
    }

    @Override
    public CompletionStage<?> onClose(WebSocket ws, int status, String reason) {
      lost(ws);
      return null;
    }

    @Override
    public void onError(WebSocket ws, Throwable problem) {
      lost(ws);
    }

    @Override
    public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
      buffer.append(data);
      if (last) {
        synchronized (Live.this) {
          if (ws != socket) return null;
          try {
            var frame = JSON.fromJson(buffer.toString(), JsonArray.class);
            String topic = frame.get(2).getAsString(), event = frame.get(3).getAsString();
            if (topic.equals("phoenix")
                && event.equals("phx_reply")
                && frame.get(1).getAsString().equals(ping)) ping = null;
            for (Channel c : channels)
              if (topic.equals(c.topic)) {
                c.receive(frame, event);
                break;
              }
          } catch (RuntimeException badFrame) {
            disconnect();
          }
          buffer.setLength(0);
        }
      }
      ws.request(1);
      return null;
    }
  }

  private final class Channel implements Subscription {
    final JsonObject query;
    final Consumer<JsonObject> rows;
    final Consumer<MantisException> error;
    String ref, topic, token = "";
    int attempts;
    boolean joined, delivering, renewable;
    JsonObject waiting;
    Future<?> deadline, credential;

    Channel(JsonObject query, Consumer<JsonObject> rows, Consumer<MantisException> error) {
      this.query = query;
      this.rows = rows;
      this.error = error;
    }

    void clear() {
      ref = null;
      topic = null;
      joined = false;
      token = "";
      if (deadline != null) deadline.cancel(false);
      if (credential != null) credential.cancel(true);
    }

    void join() {
      String id = next();
      ref = id;
      topic = "query:" + id;
      deadline =
          client.timer.schedule(
              () -> {
                synchronized (Live.this) {
                  if (id.equals(ref) && !joined) rejoin();
                }
              },
              client.timeout.toMillis(),
              TimeUnit.MILLISECONDS);
      var future = client.async(client::token);
      credential = future;
      future.whenComplete((value, e) -> {
        synchronized (Live.this) {
          if (!id.equals(ref)) return;
          if (e != null) {
            fail(client.failure(e, ""));
            return;
          }
          token = value;
          var body = new JsonObject();
          body.add("query", query);
          if (!token.isEmpty()) body.addProperty("userToken", token);
          write(ref, ref, topic, "phx_join", body);
        }
      });
    }

    void rejoin() {
      leave();
      deadline =
          client.timer.schedule(
              () -> {
                synchronized (Live.this) {
                  if (channels.contains(this) && socket != null && ref == null) join();
                }
              },
              delay(attempts++),
              TimeUnit.MILLISECONDS);
    }

    void leave() {
      String old = ref, name = topic;
      clear();
      if (old != null && socket != null) write(old, next(), name, "phx_leave", Map.of());
    }

    void receive(JsonArray frame, String event) {
      if (!frame.get(0).isJsonNull() && !ref.equals(frame.get(0).getAsString())) return;
      JsonObject body = frame.get(4).getAsJsonObject();
      if (event.equals("phx_close") || event.equals("phx_error")) {
        rejoin();
        return;
      }
      if (event.equals("phx_reply")) {
        if (!ref.equals(frame.get(1).getAsString())) return;
        boolean ok = text(body, "status", "").equals("ok");
        body = body.getAsJsonObject("response");
        if (ok) {
          deadline.cancel(false);
          joined = true;
          renewable = true;
          attempts = 0;
          failures = 0;
          event = "rows";
        } else event = "error";
      }
      if (event.equals("error")) {
        int status = body.has("status") ? body.get("status").getAsInt() : 500;
        if (renewable && status == 401 && client.tokens != null) {
          renewable = false;
          rejoin();
        } else fail(client.problem(body, status, token));
      } else if (event.equals("rows")) {
        waiting = body;
        if (!delivering) {
          delivering = true;
          client.workers.execute(this::deliver);
        }
      }
    }

    void deliver() {
      while (true) {
        JsonObject snapshot;
        synchronized (Live.this) {
          snapshot = waiting;
          waiting = null;
          if (snapshot == null) {
            delivering = false;
            return;
          }
        }
        try {
          rows.accept(snapshot);
        } catch (RuntimeException e) {
          synchronized (Live.this) {
            if (channels.contains(this)) fail(client.failure(e, token));
          }
          return;
        }
      }
    }

    void fail(MantisException e) {
      close();
      client.workers.execute(() -> error.accept(e));
    }

    @Override
    public void close() {
      synchronized (Live.this) {
        if (!channels.remove(this)) return;
        waiting = null;
        if (channels.isEmpty()) {
          clear();
          disconnect();
        } else leave();
      }
    }
  }
}
