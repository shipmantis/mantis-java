package com.shipmantis;

import static com.shipmantis.Wire.*;

import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.jspecify.annotations.Nullable;

/** Direct uploads to the bucket and authenticated file operations. */
public final class Storage {
  /** Metadata returned by storage. */
  public record StoredFile(
      String path,
      long size,
      String contentType,
      @Nullable String owner,
      String createdAt,
      @Nullable String publicUrl) {}

  /** One page and its continuation cursor. */
  public record Page(List<StoredFile> files, @Nullable String next) {}

  private record Part(int number, String url) {}

  private record Start(String uploadId, long partSize, List<Part> parts) {}

  private record Receipt(int number, String etag) {}

  private final Mantis client;

  Storage(Mantis client) {
    this.client = client;
  }

  private static String encode(String s) {
    return URLEncoder.encode(s, StandardCharsets.UTF_8);
  }

  /** Lists a page under a prefix. */
  public Page listPage(String prefix, @Nullable String after) {
    return Mantis.await(listPageAsync(prefix, after));
  }

  /** Lists a page under a prefix. Returns a cancellable future. */
  public CompletableFuture<Page> listPageAsync(String prefix, @Nullable String after) {
    return client.async(() -> {
      String path =
          "/v1/storage/files?prefix="
              + encode(prefix)
              + (after == null ? "" : "&after=" + encode(after));
      return JSON.fromJson(client.send("GET", path, null), Page.class);
    });
  }

  /** Follows every page. */
  public List<StoredFile> list(String prefix) {
    return Mantis.await(listAsync(prefix));
  }

  /** Follows every page asynchronously. */
  public CompletableFuture<List<StoredFile>> listAsync(String prefix) {
    return client.async(() -> {
      var files = new ArrayList<StoredFile>();
      String after = null;
      do {
        Page page = listPage(prefix, after);
        files.addAll(page.files());
        after = page.next();
      } while (after != null);
      return List.copyOf(files);
    });
  }

  /** Creates a download link. */
  public String url(String path) {
    return Mantis.await(urlAsync(path));
  }

  /** Creates a download link. Returns a cancellable future. */
  public CompletableFuture<String> urlAsync(String path) {
    return client.async(() -> {
      return client.post("/v1/storage/links", Map.of("path", path)).get("url").getAsString();
    });
  }

  /** Creates a signed playback link. */
  public String playbackUrl(String video, @Nullable Integer expiresIn, @Nullable String userId) {
    return Mantis.await(playbackUrlAsync(video, expiresIn, userId));
  }

  /** Creates a signed playback link. Returns a cancellable future. */
  public CompletableFuture<String> playbackUrlAsync(
      String video, @Nullable Integer expiresIn, @Nullable String userId) {
    return client.async(() -> {
      Map<String, Object> body = new HashMap<>();
      body.put("video", video);
      if (expiresIn != null) body.put("expiresIn", expiresIn);
      if (userId != null) body.put("userId", userId);
      return client.post("/v1/storage/playback", body).get("url").getAsString();
    });
  }

  /** Removes one file. */
  public void remove(String path) {
    Mantis.await(removeAsync(path));
  }

  /** Removes one file. Returns a cancellable future. */
  public CompletableFuture<Void> removeAsync(String path) {
    return client.async(() -> {
      client.send("POST", "/v1/storage/delete", Map.of("path", path));
      return null;
    });
  }

  private static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

  /** Streams a file with application/octet-stream in up to four parallel parts. */
  public StoredFile upload(String path, Path file) {
    return upload(path, file, DEFAULT_CONTENT_TYPE);
  }

  /** Streams a file with application/octet-stream. Returns a cancellable future. */
  public CompletableFuture<StoredFile> uploadAsync(String path, Path file) {
    return uploadAsync(path, file, DEFAULT_CONTENT_TYPE);
  }

  /** Streams a file in up to four parallel parts. */
  public StoredFile upload(String path, Path file, String contentType) {
    return Mantis.await(uploadAsync(path, file, contentType));
  }

  /** Streams a file in up to four parallel parts. Returns a cancellable future. */
  public CompletableFuture<StoredFile> uploadAsync(String path, Path file, String contentType) {
    return client.async(() -> {
      return transfer(
          path,
          Files.size(file),
          contentType,
          4,
          (offset, length) -> {
            InputStream input = Files.newInputStream(file);
            try {
              input.skipNBytes(offset);
              return new Slice(input, length);
            } catch (IOException e) {
              input.close();
              throw e;
            }
          });
    });
  }

  /** Uploads a byte array with application/octet-stream. */
  public StoredFile upload(String path, byte[] bytes) {
    return upload(path, bytes, DEFAULT_CONTENT_TYPE);
  }

  /** Uploads a byte array with application/octet-stream. Returns a cancellable future. */
  public CompletableFuture<StoredFile> uploadAsync(String path, byte[] bytes) {
    return uploadAsync(path, bytes, DEFAULT_CONTENT_TYPE);
  }

  /** Uploads a byte array. */
  public StoredFile upload(String path, byte[] bytes, String contentType) {
    return Mantis.await(uploadAsync(path, bytes, contentType));
  }

  /** Uploads a byte array. Returns a cancellable future. */
  public CompletableFuture<StoredFile> uploadAsync(String path, byte[] bytes, String contentType) {
    return client.async(() -> {
      return transfer(
          path,
          bytes.length,
          contentType,
          4,
          (offset, length) -> new ByteArrayInputStream(bytes, (int) offset, (int) length));
    });
  }

  /** Transfers a caller-owned, non-seekable stream sequentially with application/octet-stream. */
  public StoredFile upload(String path, InputStream stream, long size) {
    return upload(path, stream, size, DEFAULT_CONTENT_TYPE);
  }

  /** Transfers a stream without closing it with application/octet-stream. */
  public CompletableFuture<StoredFile> uploadAsync(String path, InputStream stream, long size) {
    return uploadAsync(path, stream, size, DEFAULT_CONTENT_TYPE);
  }

  /** Transfers a caller-owned, non-seekable stream sequentially. */
  public StoredFile upload(String path, InputStream stream, long size, String type) {
    return Mantis.await(uploadAsync(path, stream, size, type));
  }

  /** Transfers a stream without closing it. */
  public CompletableFuture<StoredFile> uploadAsync(
      String path, InputStream stream, long size, String type) {
    return client.async(() ->
        transfer(
            path,
            size,
            type,
            1,
            (offset, length) ->
                new Slice(
                    new FilterInputStream(stream) {
                      @Override
                      public void close() {}
                    },
                    length)));
  }

  private interface Source {
    InputStream open(long offset, long length) throws IOException;
  }

  private static final class Slice extends FilterInputStream {
    long left;

    Slice(InputStream in, long size) {
      super(in);
      left = size;
    }

    @Override
    public int read() throws IOException {
      if (left == 0) return -1;
      int value = super.read();
      if (value >= 0) left--;
      return value;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (left == 0) return -1;
      int n = super.read(b, off, (int) Math.min(left, len));
      if (n > 0) left -= n;
      return n;
    }
  }

  private StoredFile transfer(String path, long size, String type, int concurrency, Source source)
      throws Exception {
    Start start =
        JSON.fromJson(
            client.post(
                "/v1/storage/uploads", Map.of("path", path, "size", size, "contentType", type)),
            Start.class);
    var queue = new ExecutorCompletionService<Receipt>(client.workers);
    List<Future<Receipt>> running = new ArrayList<>();
    List<Receipt> receipts = new ArrayList<>();
    try {
      for (Part part : start.parts()) {
        if (running.size() == concurrency) {
          var done = queue.take();
          running.remove(done);
          receipts.add(done.get());
        }
        running.add(queue.submit(() -> put(part, start.partSize(), size, source)));
      }
      for (int i = 0; i < running.size(); i++) receipts.add(queue.take().get());
    } finally {
      running.forEach(f -> f.cancel(true));
    }
    receipts.sort(Comparator.comparingInt(Receipt::number));
    var result =
        client.post(
            "/v1/storage/uploads/complete",
            Map.of("path", path, "uploadId", start.uploadId(), "parts", receipts));
    return JSON.fromJson(result.get("file"), StoredFile.class);
  }

  private Receipt put(Part part, long partSize, long size, Source source) throws Exception {
    long offset = Math.multiplyExact(part.number() - 1L, partSize),
        length = Math.min(partSize, size - offset);
    if (offset < 0 || length < 0) throw new IOException("Invalid bucket range");
    try {
      var stream =
          HttpRequest.BodyPublishers.ofInputStream(() -> {
            try {
              return source.open(offset, length);
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            }
          });
      var body =
          length == 0
              ? HttpRequest.BodyPublishers.noBody()
              : HttpRequest.BodyPublishers.fromPublisher(stream, length);
      var req = HttpRequest.newBuilder(URI.create(part.url())).PUT(body).build();
      var r = client.http.send(req, HttpResponse.BodyHandlers.discarding());
      String tag = r.headers().firstValue("etag").orElse("");
      if (r.statusCode() / 100 != 2 || tag.isBlank())
        throw new MantisException(
            r.statusCode(),
            "Bucket refused part " + part.number(),
            tag.isBlank() ? List.of("Missing ETag") : List.of());
      return new Receipt(part.number(), tag);
    } catch (Exception e) {
      throw client.failure(e, part.url());
    }
  }
}
