# Mantis for Java

Mantis is a managed backend platform providing PostgreSQL queries, live subscriptions, built-in authentication, object storage, HLS video packaging, analytics and feature flags.
Use Java 17 or newer and add `implementation("com.shipmantis:mantis:0.1.0")` to Gradle.
Pass your project API URL and key to this example. It expects a writable `items` table with a text column named `title`.

```java
package com.shipmantis.examples;

import com.shipmantis.Mantis;
import com.shipmantis.Query;
import java.util.Map;

public class Quickstart {
    public static String run(String url, String key) {
        try (var client = Mantis.builder(url, key).build()) {
            var items = client.from("items");
            items.insert(Map.of("title", "A first task"));
            var rows = items.select(new Query().where("title", "A first task").limit(1));
            return (String) rows.get(0).get("title");
        }
    }
}
```

## Client

`Mantis.builder(url, key).branch("preview").userToken(() -> freshToken()).build()` accepts a supplier of completion stages. `client.request("GET", "/v1/schema", null, Object.class)` returns decoded JSON. Blocking operations have cancellable `Async` twins returning `CompletableFuture`.
Keep the client open across calls. The default API timeout is 30 seconds and covers token resolution, request and response body.
Catch `MantisException` for status, detail and reasons. Status zero indicates a local failure with a cause.
A `MantisHeldException` carries the typed `change()` and the complete cleaned `rawChange()` map with exact numbers. Inspect it before taking further action. Writes are never automatically retried.

## Queries

Use `client.from("items", Item.class)` for records or classes and `client.from("items")` for maps. Build filters with `new Query().where("score", "gte", 2).orderBy("score", "desc").limit(10)`. Map numbers use BigDecimal. `java.time.Instant` (ISO-8601 with zone) and `java.util.UUID` work in both rows and filters, and unknown columns are ignored on typed rows.
Select columns, offset and limit with the query builder. Comparisons are eq, ne, lt, lte, gt, gte and in.
Pass a row or list to insert. Typed rows write `null` fields as JSON `null` and omit `id` and `createdAt`; a map leaves an absent field out, while an explicit `null` clears it.
For a delete, supply the matching filters. Use `similarTo` with cosine, inner or l2 and read `_distance` on the result. Use `double[]` on a record to read both vector text and arrays.

## Live queries

`var subscription = items.live(new Query(), rows -> render(rows), error -> report(error))` starts a subscription. Close it to stop.
Each snapshot replaces the previous one. Slow readers receive the newest waiting snapshot. Channels share a socket and resolve the user token again on reconnect.

## Authentication

Use `client.auth()` to `signUp` (with or without metadata), `signIn` with a password, `sendCode` and `verifyCode`, read `me` and `signOut`. Sessions stay in memory. Close the subscription returned by onAuthChange to stop notifications. An explicit token callback takes precedence over the stored session.

## Files

Use `client.storage()` to upload a path, byte array or stream with its known length and optional content type (default `application/octet-stream`). Keep streams open until completion. File parts have no API deadline. Cancel the call to stop a transfer.
The server rejects empty files (409) and names outside ASCII letters, digits, dot, underscore and hyphen (422).
Use list for all pages, listPage for a cursor, url for a temporary link, publicUrl for a public file and remove to delete one file. playbackUrl signs a video playlist.

## Schema

`new Schema().table("items", new Schema.Definition().column("title", Schema.column("text"))).toJson()` builds the schema locally.
Definitions support optional columns, defaults, indexes, vector indexes and access rules. Add auth, folders, guardrails, webhooks and crons to the schema with their JSON settings.

## Analytics

`try (var events = new Analytics(key)) { events.capture("visit", Map.of()); events.flush(); }` uses the hosted ingestion address. The longer constructor accepts a custom URL, key, distinct id, batch size and interval. Zero disables the timer. Up to 500 events are sent at once and the newest 1000 wait in memory.
Pass a person id to capture or captureException for a single event. flagsFor leaves the cache alone. identify and reloadFeatureFlags update it. Reset rotates both ids.
Transient delivery failures retain unsent events. Permanent failures split the batch. Failed automatic deliveries and permanently refused events are logged through `System.Logger` `"com.shipmantis"` at `WARNING` with status and event name only; register `onDeliveryError` and `onDrop` to observe them in code. After a failed shutdown, flush again before closing.

## Video

Install ffmpeg with libx264 and ffprobe. Use `client.video()` to probe an input, transcode to a fresh directory and upload that directory into a folder. Probing and encoding have no SDK timeout; cancel the future to stop the process. Progress callbacks may be `null`. Uploads send up to four files at once with the master playlist last. Store the returned video id.

## Browser features

| Feature | Availability |
| --- | --- |
| Session replay | Browser SDK only |
| Page views and page leaves | Browser SDK only |
| Automatic error capture | Browser SDK only |
| Persistent browser identity | Browser SDK only |
| sendBeacon | Browser SDK only |
| React hooks | Browser SDK only |

## Development

Run `./gradlew --no-daemon spotlessCheck test javadoc assemble` with JDK 25. Set TEST_JAVA_HOME to test with JDK 17.
Gson provides record support and lossless untyped numbers without exposing JSON types in the API.

For the shared conformance runner, build the local adapter with `./gradlew --no-daemon -Pconformance prepareAdapter`. The adapter is excluded from the published library.
