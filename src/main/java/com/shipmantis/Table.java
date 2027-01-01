package com.shipmantis;

import com.google.gson.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.*;

/** Project table with a fixed row decoder. */
public final class Table<T> {
  private final Mantis client;
  private final String table;
  private final Function<JsonElement, T> decode;

  Table(Mantis client, String table, Function<JsonElement, T> decode) {
    this.client = client;
    this.table = table;
    this.decode = decode;
  }

  private JsonObject body(String op, JsonObject data) {
    data.addProperty("op", op);
    data.addProperty("table", table);
    return data;
  }

  private List<T> rows(JsonObject reply) {
    List<T> out = new ArrayList<>();
    for (var row : reply.getAsJsonArray("rows")) out.add(decode.apply(row));
    return List.copyOf(out);
  }

  private List<T> run(String op, JsonObject data) throws Exception {
    return rows(client.post("/v1/query", body(op, data)));
  }

  /** Returns matching rows. */
  public List<T> select(Query query) {
    return Mantis.await(selectAsync(query));
  }

  /** Returns matching rows. Returns a cancellable future. */
  public CompletableFuture<List<T>> selectAsync(Query query) {
    return client.async(() -> {
      return run("select", query.select());
    });
  }

  /** Inserts a row or collection of rows. */
  public List<T> insert(Object row) {
    return Mantis.await(insertAsync(row));
  }

  /** Inserts a row or collection of rows. Returns a cancellable future. */
  public CompletableFuture<List<T>> insertAsync(Object row) {
    return client.async(() -> {
      JsonArray rows = new JsonArray();
      if (row instanceof Collection<?> many) many.forEach(r -> rows.add(Wire.write(r)));
      else rows.add(Wire.write(row));
      JsonObject data = new JsonObject();
      data.add("rows", rows);
      return run("insert", data);
    });
  }

  /** Applies a patch to rows matching the filters. */
  public List<T> update(Object changes, Query where) {
    return Mantis.await(updateAsync(changes, where));
  }

  /** Applies a patch to rows matching the filters. Returns a cancellable future. */
  public CompletableFuture<List<T>> updateAsync(Object changes, Query where) {
    return client.async(() -> {
      JsonObject data = new JsonObject();
      data.add("set", Wire.write(changes));
      data.add("where", where.filters());
      return run("update", data);
    });
  }

  /** Deletes rows matching the filters. */
  public List<T> delete(Query where) {
    return Mantis.await(deleteAsync(where));
  }

  /** Deletes rows matching the filters. Returns a cancellable future. */
  public CompletableFuture<List<T>> deleteAsync(Query where) {
    return client.async(() -> {
      JsonObject data = new JsonObject();
      data.add("where", where.filters());
      return run("delete", data);
    });
  }

  /** Subscribes to whole snapshots on the shared live connection. */
  public Subscription live(Query query, Consumer<List<T>> next, Consumer<MantisException> error) {
    return client.live.add(body("select", query.select()), o -> next.accept(rows(o)), error);
  }
}
