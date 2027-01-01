package com.shipmantis;

import com.google.gson.*;
import java.util.*;
import org.jspecify.annotations.Nullable;

/** A guarded write awaiting approval. */
public final class MantisHeldException extends MantisException {
  private static final long serialVersionUID = 1;

  /** Scope and reason for a held write. */
  public record Write(
      String table, String op, long affectedRows, boolean unfiltered, String reason, String detail)
      implements java.io.Serializable {}

  /** Change awaiting review. */
  public record Change(
      String id,
      String kind,
      String status,
      String origin,
      @Nullable Write writeOp,
      String createdAt)
      implements java.io.Serializable {}

  private final Change change;
  private final String rawChangeJson;

  MantisHeldException(String detail, Change change, String rawChangeJson) {
    super(202, detail, List.of());
    this.change = change;
    this.rawChangeJson = rawChangeJson;
  }

  /** Returns the pending change. */
  public Change change() {
    return change;
  }

  /** Returns the complete pending change with exact numbers and cleaned server text. */
  public Map<String, @Nullable Object> rawChange() {
    JsonElement root = JsonParser.parseString(rawChangeJson);
    if (!root.isJsonObject()) return Map.of();
    return toMap(root.getAsJsonObject());
  }

  private static Map<String, @Nullable Object> toMap(JsonObject obj) {
    Map<String, @Nullable Object> map = new LinkedHashMap<>();
    for (var entry : obj.entrySet()) map.put(entry.getKey(), toValue(entry.getValue()));
    return Collections.unmodifiableMap(map);
  }

  private static @Nullable Object toValue(JsonElement el) {
    if (el == null || el.isJsonNull()) return null;
    if (el.isJsonObject()) return toMap(el.getAsJsonObject());
    if (el.isJsonArray()) {
      List<@Nullable Object> list = new ArrayList<>();
      for (var item : el.getAsJsonArray()) list.add(toValue(item));
      return Collections.unmodifiableList(list);
    }
    JsonPrimitive p = el.getAsJsonPrimitive();
    if (p.isBoolean()) return p.getAsBoolean();
    if (p.isNumber()) return p.getAsBigDecimal();
    return p.getAsString();
  }
}
