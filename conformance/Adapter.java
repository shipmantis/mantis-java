package com.shipmantis.conformance;

import com.google.gson.*;
import com.google.gson.reflect.TypeToken;
import com.shipmantis.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

public class Adapter implements AutoCloseable {
  static final Gson JSON =
      new GsonBuilder()
          .setObjectToNumberStrategy(ToNumberPolicy.BIG_DECIMAL)
          .serializeNulls()
          .create();
  static final TypeToken<Map<String, Object>> MAP = new TypeToken<>() {};
  protected Mantis client;
  protected Analytics analytics;
  protected final Map<String, Subscription> handles = new HashMap<>();

  protected String language() {
    return "java";
  }

  protected static Map<String, Object> fields(JsonElement o) {
    return JSON.fromJson(o, MAP);
  }

  protected static String str(JsonObject o, String key) {
    return o.has(key) && !o.get(key).isJsonNull() ? o.get(key).getAsString() : null;
  }

  protected static String string(JsonArray a, int i) {
    return a.size() > i && !a.get(i).isJsonNull() ? a.get(i).getAsString() : null;
  }

  protected static JsonObject obj(JsonArray a, int i) {
    return a.size() > i && a.get(i).isJsonObject() ? a.get(i).getAsJsonObject() : new JsonObject();
  }

  protected static JsonArray array(JsonObject o, String key) {
    return o.has(key) ? o.getAsJsonArray(key) : new JsonArray();
  }

  private static synchronized void emit(Object data) {
    System.out.writeBytes((JSON.toJson(data) + "\n").getBytes(StandardCharsets.UTF_8));
    System.out.flush();
  }

  protected static void event(String handle, String name, Object value) {
    emit(Map.of("event", name, "handle", handle, "value", JSON.toJsonTree(value)));
  }

  protected static JsonObject error(Throwable t) {
    JsonObject o = new JsonObject();
    MantisException e = t instanceof MantisException m ? m : null;
    o.addProperty(
        "kind",
        e == null
            ? "usage"
            : e instanceof MantisHeldException ? "held" : e.status() == 0 ? "transport" : "mantis");
    o.addProperty("status", e == null || e.status() == 0 ? null : e.status());
    o.addProperty("detail", e == null ? "Invalid argument" : e.detail());
    o.add("reasons", JSON.toJsonTree(e == null ? List.of() : e.reasons()));
    o.add(
        "change", JSON.toJsonTree(e instanceof MantisHeldException held ? held.rawChange() : null));
    return o;
  }

  protected Mantis create(String url, String key, String branch, Supplier<String> tokens) {
    var b = Mantis.builder(url, key).branch(branch);
    if (tokens != null) b.userToken(() -> CompletableFuture.completedFuture(tokens.get()));
    return b.build();
  }

  void open(JsonObject o) {
    close();
    String url = str(o, "url"), key = str(o, "key");
    var tokens = array(o, "tokens");
    var index = new AtomicInteger();
    client =
        create(
            url,
            key,
            Objects.toString(str(o, "branch"), ""),
            tokens.isEmpty()
                ? null
                : () -> string(tokens, Math.min(index.getAndIncrement(), tokens.size() - 1)));
    if (o.has("analytics")) {
      var opts = o.getAsJsonObject("analytics");
      analytics =
          new Analytics(
              url,
              key,
              str(opts, "distinctId"),
              opts.has("maxBatchSize") ? opts.get("maxBatchSize").getAsInt() : 20,
              Duration.ofMillis(opts.get("flushIntervalMs").getAsLong()));
    }
  }

  protected static Query query(Query q, JsonObject o) {
    if (o.has("columns")) q.columns(JSON.fromJson(o.get("columns"), String[].class));
    if (o.has("where")) fields(o.get("where")).forEach(q::where);
    if (o.has("limit")) q.limit(o.get("limit").getAsInt());
    if (o.has("offset")) q.offset(o.get("offset").getAsInt());
    for (var v : array(o, "orderBy")) {
      var p = v.getAsJsonObject();
      q.orderBy(str(p, "column"), Objects.toString(str(p, "direction"), "asc"));
    }
    if (o.has("similarTo")) {
      var s = o.getAsJsonObject("similarTo");
      q.similarTo(
          str(s, "column"),
          JSON.fromJson(s.get("vector"), double[].class),
          Objects.toString(str(s, "metric"), "cosine"));
    }
    return q;
  }

  protected static void schema(Schema s, JsonObject o) {
    o.getAsJsonObject("tables")
        .entrySet()
        .forEach(entry -> {
          Schema.Definition d = new Schema.Definition();
          var table = entry.getValue().getAsJsonObject();
          table
              .getAsJsonObject("columns")
              .entrySet()
              .forEach(field -> {
                var col = field.getValue().getAsJsonObject();
                var c =
                    col.has("dimensions")
                        ? Schema.vector(col.get("dimensions").getAsInt())
                        : Schema.column(str(col, "type"));
                if (col.has("optional") && col.get("optional").getAsBoolean()) c = c.optional();
                if (col.has("default"))
                  c = c.defaultValue(JSON.fromJson(col.get("default"), Object.class));
                d.column(field.getKey(), c);
              });
          for (var idx : array(table, "indexes")) d.index(JSON.fromJson(idx, String[].class));
          for (var idx : array(table, "vectorIndexes")) {
            var v = idx.getAsJsonObject();
            d.vectorIndex(str(v, "column"), str(v, "metric"));
          }
          if (table.has("rules"))
            table
                .getAsJsonObject("rules")
                .entrySet()
                .forEach(rule -> d.rule(rule.getKey(), fields(rule.getValue())));
          s.table(entry.getKey(), d);
        });
    if (o.has("auth")) s.auth(fields(o.get("auth")));
    if (o.has("guardrails")) s.guardrails(fields(o.get("guardrails")));
    if (o.has("storage"))
      o.getAsJsonObject("storage")
          .entrySet()
          .forEach(f -> s.folder(f.getKey(), fields(f.getValue())));
    if (o.has("webhooks"))
      o.getAsJsonObject("webhooks")
          .entrySet()
          .forEach(f -> s.webhook(f.getKey(), fields(f.getValue())));
    if (o.has("crons"))
      o.getAsJsonObject("crons").entrySet().forEach(f -> s.cron(f.getKey(), fields(f.getValue())));
  }

  protected static Object encoded(Video.Transcoded v) {
    return Map.of("dir", v.directory().toString(), "source", v.source(), "rungs", v.rungs());
  }

  protected Object dispatch(String op, String table, String h, JsonArray a) {
    JsonObject o = obj(a, 0), p = obj(a, 1);
    switch (op) {
      case "hello":
        return Map.of("language", language(), "version", "0.1.0", "gaps", List.of());
      case "open":
        open(o);
        break;
      case "request":
        return client.request(
            string(a, 0), string(a, 1), a.size() > 2 ? a.get(2) : null, Object.class);
      case "select":
        return client.from(table).select(query(new Query(), o));
      case "insert":
        return client.from(table).insert(JSON.fromJson(a.get(0), Object.class));
      case "update":
        return client.from(table).update(fields(o.get("set")), query(new Query(), o));
      case "delete":
        return client.from(table).delete(query(new Query(), o));
      case "live":
        handles.put(
            h,
            client
                .from(table)
                .live(
                    query(new Query(), o),
                    rows -> event(h, "rows", rows),
                    e -> event(h, "error", error(e))));
        break;
      case "stop":
        var sub = handles.remove(h);
        if (sub != null) sub.close();
        break;
      case "listenAuth":
        handles.put(h, client.auth().onAuthChange(u -> event(h, "auth", u)));
        break;
      case "signUp":
        return client.auth().signUp(string(a, 0), string(a, 1), fields(obj(a, 2)));
      case "signIn":
        return client.auth().signIn(string(a, 0), string(a, 1));
      case "verifyCode":
        return client.auth().verifyCode(string(a, 0), string(a, 1));
      case "sendCode":
        return client.auth().sendCode(string(a, 0));
      case "me":
        return client.auth().me();
      case "getToken":
        return client.auth().getToken();
      case "setToken":
        client.auth().setToken(string(a, 0));
        break;
      case "signOut":
        client.auth().signOut();
        break;
      case "upload":
        return client
            .storage()
            .upload(string(a, 0), Path.of(string(a, 1)), str(obj(a, 2), "contentType"));
      case "url":
        return client.storage().url(string(a, 0));
      case "playbackUrl":
        return client
            .storage()
            .playbackUrl(
                string(a, 0),
                p.has("expiresIn") ? p.get("expiresIn").getAsInt() : null,
                str(p, "userId"));
      case "list":
        return client.storage().list(string(a, 0));
      case "listPage":
        return client.storage().listPage(string(a, 0), string(a, 1));
      case "remove":
        client.storage().remove(string(a, 0));
        break;
      case "schema":
        var definition = new Schema();
        schema(definition, o);
        return JsonParser.parseString(definition.toJson());
      case "captureFor":
        analytics.capture(string(a, 1), fields(obj(a, 2)), string(a, 0));
        break;
      case "captureExceptionFor":
        analytics.captureException(
            new RuntimeException(str(p, "message")), fields(obj(a, 2)), string(a, 0));
        break;
      case "capture":
        analytics.capture(string(a, 0), fields(p), string(a, 2));
        break;
      case "captureException":
        analytics.captureException(new RuntimeException(str(o, "message")), fields(p), null);
        break;
      case "identify":
        analytics.identify(string(a, 0), fields(p));
        break;
      case "reset":
        analytics.reset();
        break;
      case "listenFlags":
        handles.put(h, analytics.onFeatureFlags(v -> event(h, "flags", v)));
        break;
      case "reloadFeatureFlags":
        return analytics.reloadFeatureFlags();
      case "flagsFor":
        return analytics.flagsFor(string(a, 0), fields(p));
      case "getFeatureFlag":
        return analytics.getFeatureFlag(string(a, 0));
      case "isFeatureEnabled":
        return analytics.isFeatureEnabled(string(a, 0));
      case "getDistinctId":
        return analytics.distinctId();
      case "getSessionId":
        return analytics.sessionId();
      case "flush":
        analytics.flush();
        break;
      case "shutdown":
        analytics.shutdown();
        break;
      case "probe":
        return client.video().probe(Path.of(string(a, 0)), str(p, "ffprobe"));
      case "transcode":
        return encoded(
            client
                .video()
                .transcode(
                    Path.of(string(a, 0)),
                    Path.of(string(a, 1)),
                    str(obj(a, 2), "ffmpeg"),
                    str(obj(a, 2), "ffprobe"),
                    fraction -> {}));
      case "uploadVideo":
        return client
            .video()
            .upload(Path.of(string(a, 0)), str(p, "folder"), str(p, "id"), (done, total) -> {});
      default:
        throw new IllegalArgumentException("Unknown operation");
    }
    return null;
  }

  public void close() {
    handles.values().forEach(Subscription::close);
    handles.clear();
    if (client != null) {
      client.close();
      client = null;
    }
    if (analytics != null) {
      var old = analytics;
      analytics = null;
      try {
        old.close();
      } catch (MantisException delivery) {
        if (delivery.status() < 500) throw delivery;
      }
    }
  }

  public void run() throws IOException {
    var reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    for (String line; (line = reader.readLine()) != null; ) {
      var req = JsonParser.parseString(line).getAsJsonObject();
      var out = new JsonObject();
      out.add("id", req.get("id"));
      try {
        out.add(
            "result",
            JSON.toJsonTree(
                dispatch(
                    str(req, "op"),
                    str(req, "table"),
                    str(req, "handle"),
                    req.getAsJsonArray("args"))));
      } catch (RuntimeException e) {
        out.add("error", error(e));
      }
      emit(out);
    }
  }

  public static void main(String[] args) throws IOException {
    try (var adapter = new Adapter()) {
      adapter.run();
    }
  }
}
