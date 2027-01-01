package com.shipmantis;

import static com.shipmantis.Wire.JSON;

import com.google.gson.JsonObject;
import java.util.*;
import org.jspecify.annotations.Nullable;

/** Builds projections, comparisons, pagination and nearest-neighbour searches. */
public final class Query {
  private final JsonObject options = new JsonObject();
  private final JsonObject filters = new JsonObject();
  private final List<Map<String, String>> orders = new ArrayList<>();

  /** Starts an unrestricted select. */
  public Query() {}

  /** Projects named columns. */
  public Query columns(String... names) {
    options.add("columns", JSON.toJsonTree(names));
    return this;
  }

  /** Matches a literal, including explicit null. */
  public Query where(String column, @Nullable Object value) {
    filters.add(column, JSON.toJsonTree(value));
    return this;
  }

  /** Adds eq, ne, lt, lte, gt, gte or in to a column's conditions. */
  public Query where(String column, String op, @Nullable Object value) {
    if (!Set.of("eq", "ne", "lt", "lte", "gt", "gte", "in").contains(op))
      throw new IllegalArgumentException("Unknown comparison");
    JsonObject conditions =
        filters.has(column) ? filters.getAsJsonObject(column) : new JsonObject();
    conditions.add(op, JSON.toJsonTree(value));
    filters.add(column, conditions);
    return this;
  }

  /** Adds an asc or desc order key. */
  public Query orderBy(String column, String direction) {
    orders.add(Map.of("column", column, "direction", direction));
    return this;
  }

  /** Limits the result count. */
  public Query limit(int count) {
    options.addProperty("limit", count);
    return this;
  }

  /** Skips the first rows. */
  public Query offset(int count) {
    options.addProperty("offset", count);
    return this;
  }

  /** Searches by cosine, l2 or inner distance. Include _distance on typed results. */
  public Query similarTo(String column, double[] vector, String metric) {
    options.add(
        "similarTo", JSON.toJsonTree(Map.of("column", column, "vector", vector, "metric", metric)));
    return this;
  }

  JsonObject filters() {
    return filters.deepCopy();
  }

  JsonObject select() {
    var out = options.deepCopy();
    if (filters.size() > 0) out.add("where", filters());
    if (!orders.isEmpty()) out.add("orderBy", JSON.toJsonTree(orders));
    return out;
  }
}
