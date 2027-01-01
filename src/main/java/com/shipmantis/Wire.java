package com.shipmantis;

import com.google.gson.*;
import com.google.gson.reflect.TypeToken;
import com.google.gson.stream.*;
import java.io.IOException;
import java.time.*;
import java.util.Map;

final class Wire {
  static final Gson JSON =
      new GsonBuilder()
          .registerTypeAdapter(
              double[].class,
              (JsonDeserializer<double[]>)
                  (json, type, context) -> {
                    var values =
                        json.isJsonPrimitive()
                            ? JsonParser.parseString(json.getAsString()).getAsJsonArray()
                            : json.getAsJsonArray();
                    double[] result = new double[values.size()];
                    for (int i = 0; i < result.length; i++) result[i] = values.get(i).getAsDouble();
                    return result;
                  })
          .registerTypeAdapter(
              Instant.class,
              new TypeAdapter<Instant>() {
                @Override
                public void write(JsonWriter out, Instant value) throws IOException {
                  out.value(value.toString());
                }

                @Override
                public Instant read(JsonReader in) throws IOException {
                  return OffsetDateTime.parse(in.nextString()).toInstant();
                }
              }.nullSafe())
          .serializeNulls()
          .setObjectToNumberStrategy(ToNumberPolicy.BIG_DECIMAL)
          .setStrictness(Strictness.STRICT)
          .create();
  static final TypeToken<Map<String, Object>> MAP = new TypeToken<>() {};

  static String text(JsonObject o, String name, String fallback) {
    return o.has(name) && !o.get(name).isJsonNull() ? o.get(name).getAsString() : fallback;
  }

  static JsonObject write(Object row) {
    JsonObject obj = JSON.toJsonTree(row).getAsJsonObject();
    if (!(row instanceof Map)) {
      obj.remove("id");
      obj.remove("createdAt");
    }
    return obj;
  }

  private Wire() {}
}
