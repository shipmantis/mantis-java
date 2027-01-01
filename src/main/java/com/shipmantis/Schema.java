package com.shipmantis;

import java.util.*;
import org.jspecify.annotations.Nullable;

/** Builds the portable schema representation understood by the runtime. */
public final class Schema {
  private final Map<String, Object> data = new LinkedHashMap<>();
  private final Map<String, Definition> tables = new LinkedHashMap<>();

  /** Starts an empty schema. */
  public Schema() {
    data.put("tables", tables);
  }

  /** Adds a table definition. */
  public Schema table(String name, Definition definition) {
    tables.put(name, definition);
    return this;
  }

  /** Configures external or built-in authentication. */
  public Schema auth(Map<String, ?> settings) {
    data.put("auth", settings);
    return this;
  }

  /** Sets write guardrails. */
  public Schema guardrails(Map<String, ?> settings) {
    data.put("guardrails", settings);
    return this;
  }

  private final Map<String, Object> storage = new LinkedHashMap<>(),
      webhooks = new LinkedHashMap<>(),
      crons = new LinkedHashMap<>();

  /** Defines storage limits, content types and file rules. */
  public Schema folder(String name, Map<String, ?> settings) {
    storage.put(name, settings);
    data.put("storage", storage);
    return this;
  }

  /** Adds a change webhook. */
  public Schema webhook(String name, Map<String, ?> settings) {
    webhooks.put(name, settings);
    data.put("webhooks", webhooks);
    return this;
  }

  /** Adds a scheduled request. */
  public Schema cron(String name, Map<String, ?> settings) {
    crons.put(name, settings);
    data.put("crons", crons);
    return this;
  }

  /** Serializes the current definition. */
  public String toJson() {
    var copy = new LinkedHashMap<>(data);
    Map<String, Object> definitions = new LinkedHashMap<>();
    tables.forEach((name, d) -> definitions.put(name, d.build()));
    copy.put("tables", definitions);
    return Wire.JSON.toJson(copy);
  }

  /** Creates a column of a runtime type. */
  public static Column column(String type) {
    return new Column(Map.of("type", type));
  }

  /** Creates a fixed-width embedding column. */
  public static Column vector(int dimensions) {
    return new Column(Map.of("type", "vector", "dimensions", dimensions));
  }

  /** Immutable column builder. */
  public static final class Column extends AbstractMap<String, Object> {
    private final Map<String, Object> fields;

    private Column(Map<String, Object> values) {
      fields = Collections.unmodifiableMap(values);
    }

    private Column with(String key, @Nullable Object value) {
      var copy = new LinkedHashMap<>(fields);
      copy.put(key, value);
      return new Column(copy);
    }

    /** Allows nulls. */
    public Column optional() {
      return with("optional", true);
    }

    /** Sets a default, including explicit null. */
    public Column defaultValue(@Nullable Object value) {
      return with("default", value);
    }

    @Override
    public Set<Entry<String, Object>> entrySet() {
      return fields.entrySet();
    }
  }

  /** Columns, indexes and operation-specific rules. */
  public static final class Definition {
    private final Map<String, Column> columns = new LinkedHashMap<>();
    private final List<List<String>> keys = new ArrayList<>();
    private final List<Map<String, String>> vectors = new ArrayList<>();
    private final Map<String, Object> access = new LinkedHashMap<>();

    /** Starts an empty table. */
    public Definition() {}

    /** Adds a named column. */
    public Definition column(String name, Column column) {
      columns.put(name, column);
      return this;
    }

    /** Adds an ordered composite index. */
    public Definition index(String... names) {
      keys.add(List.of(names));
      return this;
    }

    /** Adds a similarity index. */
    public Definition vectorIndex(String column, String metric) {
      vectors.add(Map.of("column", column, "metric", metric));
      return this;
    }

    /** Sets a predicate for one operation. */
    public Definition rule(String operation, Map<String, ?> rule) {
      access.put(operation, rule);
      return this;
    }

    private Map<String, Object> build() {
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("columns", columns);
      if (!keys.isEmpty()) out.put("indexes", keys);
      if (!vectors.isEmpty()) out.put("vectorIndexes", vectors);
      if (!access.isEmpty()) out.put("rules", access);
      return out;
    }
  }
}
