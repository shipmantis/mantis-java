package com.shipmantis;

import static com.shipmantis.Wire.JSON;
import static org.junit.jupiter.api.Assertions.*;

import com.google.gson.JsonParser;
import com.sun.net.httpserver.*;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class VideoTest {
  static final String KEY = "test-video-project-key";

  public static final class FakeTool {
    public static void main(String[] args) throws Exception {
      String mode = args[0];
      switch (mode) {
        case "slow-probe" -> {
          Thread.sleep(300);
          System.err.println("WARNING: deprecated pixel format used");
          System.err.flush();
          System.out.println(
              "{\"streams\":[{\"codec_type\":\"video\",\"width\":640,\"height\":360}],\"format\":{\"duration\":\"4.0\"}}");
        }
        case "hang" -> {
          Files.writeString(Path.of(args[1]), Long.toString(ProcessHandle.current().pid()));
          Thread.sleep(30_000);
        }
        case "fail-stderr" -> {
          System.out.println("out_time_us=100000");
          System.out.flush();
          System.err.print("A".repeat(1000));
          System.err.print(" " + KEY + " https://secret.invalid/private ");
          System.err.print("Z".repeat(2400));
          System.err.println("TAIL_MARKER");
          System.err.flush();
          System.exit(1);
        }
        case "progress-flood" -> {
          Files.writeString(Path.of(args[1]), Long.toString(ProcessHandle.current().pid()));
          for (int i = 0; i < 50_000; i++) {
            System.out.println("out_time_us=" + (i * 1000));
            System.out.flush();
          }
          Thread.sleep(30_000);
        }
        case "noop-encode" -> {
          // Succeed immediately without needing progress callback
        }
        default -> System.exit(2);
      }
    }
  }

  private static String wrapper(Path dir, String name, String mode, String extraArg)
      throws IOException {
    String javaBin = ProcessHandle.current().info().command().orElse("java");
    String cp = System.getProperty("java.class.path");
    boolean win = System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("win");
    String extra = extraArg == null ? "" : " \"" + extraArg + "\"";
    if (win) {
      Path script = dir.resolve(name + ".cmd");
      String body =
          "@echo off\r\n\""
              + javaBin
              + "\" -cp \""
              + cp
              + "\" "
              + FakeTool.class.getName()
              + " "
              + mode
              + extra
              + "\r\n";
      Files.writeString(script, body, StandardCharsets.UTF_8);
      return script.toString();
    } else {
      Path script = dir.resolve(name + ".sh");
      String body =
          "#!/bin/sh\nexec \""
              + javaBin
              + "\" -cp \""
              + cp
              + "\" '"
              + FakeTool.class.getName()
              + "' "
              + mode
              + extra
              + "\n";
      Files.writeString(script, body, StandardCharsets.UTF_8);
      script.toFile().setExecutable(true);
      return script.toString();
    }
  }

  @Test
  void probeHasNoApiTimeoutAndSeparatesStderr(@TempDir Path dir) throws Exception {
    String tool = wrapper(dir, "slow-probe", "slow-probe", null);
    try (var client =
        Mantis.builder("http://127.0.0.1:1", KEY).timeout(Duration.ofMillis(100)).build()) {
      Video.Source s = client.video().probe(dir.resolve("in.mp4"), tool);
      assertEquals(640, s.width());
      assertEquals(360, s.height());
      assertEquals(4.0, s.duration());
    }
  }

  @Test
  void cancellingProbeKillsProcess(@TempDir Path dir) throws Exception {
    Path pidFile = dir.resolve("pid.txt");
    String tool = wrapper(dir, "hang", "hang", pidFile.toString());
    try (var client = Mantis.builder("http://127.0.0.1:1", KEY).build()) {
      var future = client.video().probeAsync(dir.resolve("in.mp4"), tool);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while ((!Files.exists(pidFile) || Files.size(pidFile) == 0) && System.nanoTime() < deadline)
        Thread.sleep(20);
      assertTrue(Files.exists(pidFile));
      long pid = Long.parseLong(Files.readString(pidFile).trim());
      future.cancel(true);
      var handle = ProcessHandle.of(pid);
      if (handle.isPresent()) {
        handle.get().onExit().get(3, TimeUnit.SECONDS);
        assertFalse(handle.get().isAlive());
      }
    }
  }

  @Test
  void failingToolReportsCleanedStderrTailWithoutStdout(@TempDir Path dir) throws Exception {
    String tool = wrapper(dir, "fail", "fail-stderr", null);
    try (var client = Mantis.builder("http://127.0.0.1:1", KEY).build()) {
      var e =
          assertThrows(
              MantisException.class, () -> client.video().probe(dir.resolve("in.mp4"), tool));
      String msg = e.getMessage();
      assertTrue(msg.contains("TAIL_MARKER"), msg);
      assertFalse(msg.contains("out_time_us"), msg);
      assertFalse(msg.contains(KEY), msg);
      assertFalse(msg.contains("https://secret.invalid"), msg);
      assertFalse(msg.contains("AAAA"), msg);
      assertTrue(
          msg.length() <= 2200, "Expected bounded error message, got length " + msg.length());
    }
  }

  @Test
  void throwingProgressCallbackKillsFfmpegAndSurfacesException(@TempDir Path dir) throws Exception {
    Path pidFile = dir.resolve("flood.pid");
    String probe = wrapper(dir, "probe", "slow-probe", null);
    String ffmpeg = wrapper(dir, "flood", "progress-flood", pidFile.toString());
    var boom = new IllegalStateException("stop-progress");
    try (var client = Mantis.builder("http://127.0.0.1:1", KEY).build()) {
      var e =
          assertThrows(
              MantisException.class,
              () ->
                  client
                      .video()
                      .transcode(
                          dir.resolve("in.mp4"),
                          dir.resolve("out"),
                          ffmpeg,
                          probe,
                          p -> {
                            throw boom;
                          }));
      assertSame(boom, e.getCause());
      assertTrue(Files.exists(pidFile));
      long pid = Long.parseLong(Files.readString(pidFile).trim());
      var handle = ProcessHandle.of(pid);
      if (handle.isPresent()) {
        handle.get().onExit().get(3, TimeUnit.SECONDS);
        assertFalse(handle.get().isAlive());
      }
    }
  }

  @Test
  void nullProgressCallbackWorksForTranscodeAndUpload(@TempDir Path dir) throws Exception {
    String probe = wrapper(dir, "probe2", "slow-probe", null);
    String ffmpeg = wrapper(dir, "noop", "noop-encode", null);
    try (var client = Mantis.builder("http://127.0.0.1:1", KEY).build()) {
      var transcoded =
          client.video().transcode(dir.resolve("in.mp4"), dir.resolve("out"), ffmpeg, probe, null);
      assertEquals(List.of("360p"), transcoded.rungs());
    }
  }

  private static Path createPackage(Path root, int segments) throws IOException {
    Path pkg = root.resolve("pkg");
    Path rung = pkg.resolve("360p");
    Files.createDirectories(rung);
    Files.writeString(
        pkg.resolve("master.m3u8"),
        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\n360p/index.m3u8\n");
    Files.write(pkg.resolve("poster.jpg"), new byte[] {1, 2, 3});
    Files.writeString(pkg.resolve("sub.vtt"), "WEBVTT\n");
    var playlist = new StringBuilder("#EXTM3U\n");
    for (int i = 0; i < segments; i++) {
      String seg = String.format("seg_%05d.ts", i);
      playlist.append("#EXTINF:6.0,\n").append(seg).append("\n");
      Files.write(rung.resolve(seg), new byte[] {4, 5, 6});
    }
    Files.writeString(rung.resolve("index.m3u8"), playlist.toString());
    return pkg;
  }

  @Test
  void uploadRunsFourParallelWorkersInStepsWithOrderedProgressAndRollback(@TempDir Path dir)
      throws Exception {
    Path pkg = createPackage(dir, 6);
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setExecutor(Executors.newCachedThreadPool());
    String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    var inFlight = new AtomicInteger();
    var maxInFlight = new AtomicInteger();
    var completed = new CopyOnWriteArrayList<String>();
    var deleted = new CopyOnWriteArrayList<String>();
    var started = new CopyOnWriteArrayList<String>();
    var failSecondSeg = new AtomicBoolean(false);
    var fourStarted = new CountDownLatch(4);
    var releaseOtherSegments = new CountDownLatch(1);

    server.createContext(
        "/",
        x -> {
          try (x) {
            String path = x.getRequestURI().getPath();
            String body =
                x.getRequestMethod().equals("PUT")
                    ? ""
                    : new String(x.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            if (x.getRequestMethod().equals("PUT")) {
              x.getRequestBody().transferTo(OutputStream.nullOutputStream());
              String rel = path.substring("/put/".length());
              started.add(rel);
              int cur = inFlight.incrementAndGet();
              maxInFlight.accumulateAndGet(cur, Math::max);
              try {
                if (failSecondSeg.get() && rel.endsWith(".ts")) {
                  fourStarted.countDown();
                  fourStarted.await(3, TimeUnit.SECONDS);
                  if (rel.endsWith("seg_00001.ts")) {
                    releaseOtherSegments.countDown();
                    x.sendResponseHeaders(500, -1);
                    return;
                  }
                  releaseOtherSegments.await(3, TimeUnit.SECONDS);
                  Thread.sleep(60);
                } else {
                  Thread.sleep(80);
                }
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              } finally {
                inFlight.decrementAndGet();
              }
              x.getResponseHeaders().add("etag", "\"e\"");
              x.sendResponseHeaders(200, 0);
              return;
            }
            String resp;
            if (path.equals("/v1/storage/uploads")) {
              String remote =
                  JsonParser.parseString(body).getAsJsonObject().get("path").getAsString();
              resp =
                  JSON.toJson(
                      Map.of(
                          "uploadId",
                          "u",
                          "partSize",
                          1024,
                          "parts",
                          List.of(Map.of("number", 1, "url", baseUrl + "/put/" + remote))));
            } else if (path.equals("/v1/storage/uploads/complete")) {
              String remote =
                  JsonParser.parseString(body).getAsJsonObject().get("path").getAsString();
              completed.add(remote);
              resp =
                  JSON.toJson(
                      Map.of("file", Map.of("path", remote, "publicUrl", baseUrl + "/" + remote)));
            } else if (path.equals("/v1/storage/delete")) {
              String remote =
                  JsonParser.parseString(body).getAsJsonObject().get("path").getAsString();
              deleted.add(remote);
              x.sendResponseHeaders(204, -1);
              return;
            } else {
              resp = "{}";
            }
            byte[] out = resp.getBytes(StandardCharsets.UTF_8);
            x.sendResponseHeaders(200, out.length);
            x.getResponseBody().write(out);
          }
        });
    server.start();
    try (var client = Mantis.builder(baseUrl, KEY).build()) {
      var seenProgress = new ArrayList<Integer>();
      var concurrentProgress = new AtomicBoolean(false);
      var inProgress = new AtomicBoolean(false);
      var uploaded =
          client
              .video()
              .upload(
                  pkg,
                  "videos",
                  "v1",
                  (done, total) -> {
                    if (!inProgress.compareAndSet(false, true)) concurrentProgress.set(true);
                    try {
                      assertEquals(10, total);
                      seenProgress.add(done);
                      try {
                        Thread.sleep(5);
                      } catch (InterruptedException ignored) {
                      }
                    } finally {
                      inProgress.set(false);
                    }
                  });
      assertEquals(10, uploaded.files());
      assertFalse(concurrentProgress.get());
      assertEquals(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), seenProgress);
      assertTrue(
          maxInFlight.get() >= 2 && maxInFlight.get() <= 4, "maxInFlight=" + maxInFlight.get());
      int lastStep1 = -1, firstSeg = 100, masterIdx = -1;
      for (int i = 0; i < completed.size(); i++) {
        String p = completed.get(i);
        if (p.endsWith("master.m3u8")) masterIdx = i;
        else if (p.endsWith(".ts")) firstSeg = Math.min(firstSeg, i);
        else lastStep1 = Math.max(lastStep1, i);
      }
      assertTrue(lastStep1 < firstSeg, "Step 1 must finish before segments: " + completed);
      assertEquals(9, masterIdx, "master.m3u8 must be last: " + completed);

      // Also verify null progress works
      var uploadedNull = client.video().upload(pkg, "videos", "v2", null);
      assertEquals(10, uploadedNull.files());

      // Verify failure stops starting new files, lets running finish, removes all finished
      completed.clear();
      deleted.clear();
      started.clear();
      failSecondSeg.set(true);
      assertThrows(MantisException.class, () -> client.video().upload(pkg, "videos", "v3", null));
      long startedSegs = started.stream().filter(s -> s.endsWith(".ts")).count();
      assertEquals(4, startedSegs, "Expected no new segments started after failure: " + started);
      assertFalse(started.stream().anyMatch(s -> s.endsWith("master.m3u8")));
      assertEquals(Set.copyOf(completed), Set.copyOf(deleted));
      assertEquals(
          6, deleted.size(), "Expected 3 step-1 + 3 finished segments deleted: " + deleted);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void cancelledUploadRemovesFilesWhoseCompletionAnswerNeverArrived(@TempDir Path dir)
      throws Exception {
    Path pkg = createPackage(dir, 4);
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var handlers = Executors.newCachedThreadPool();
    server.setExecutor(handlers);
    String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    var stored = ConcurrentHashMap.<String>newKeySet();
    var segmentsStored = new CountDownLatch(4);
    var release = new CountDownLatch(1);
    server.createContext(
        "/",
        x -> {
          try (x) {
            String path = x.getRequestURI().getPath();
            byte[] body = x.getRequestBody().readAllBytes();
            if (x.getRequestMethod().equals("PUT")) {
              x.getResponseHeaders().add("etag", "\"e\"");
              x.sendResponseHeaders(200, -1);
              return;
            }
            String remote =
                JsonParser.parseString(new String(body, StandardCharsets.UTF_8))
                    .getAsJsonObject()
                    .get("path")
                    .getAsString();
            if (path.equals("/v1/storage/delete")) {
              boolean existed = stored.remove(remote);
              x.sendResponseHeaders(existed ? 204 : 404, -1);
              return;
            }
            Object answer;
            if (path.equals("/v1/storage/uploads/complete")) {
              stored.add(remote);
              if (remote.endsWith(".ts")) {
                segmentsStored.countDown();
                try {
                  release.await();
                } catch (InterruptedException e) {
                  return;
                }
              }
              answer = Map.of("file", Map.of("path", remote));
            } else {
              answer =
                  Map.of(
                      "uploadId",
                      "u",
                      "partSize",
                      1024,
                      "parts",
                      List.of(Map.of("number", 1, "url", baseUrl + "/put/" + remote)));
            }
            byte[] out = JSON.toJson(answer).getBytes(StandardCharsets.UTF_8);
            x.sendResponseHeaders(200, out.length);
            x.getResponseBody().write(out);
          }
        });
    server.start();
    try (var client = Mantis.builder(baseUrl, KEY).build()) {
      var upload = client.video().uploadAsync(pkg, "videos", "v1", null);
      assertTrue(segmentsStored.await(10, TimeUnit.SECONDS));
      upload.cancel(true);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (!stored.isEmpty() && System.nanoTime() < deadline) Thread.sleep(20);
      assertEquals(Set.of(), Set.copyOf(stored));
    } finally {
      release.countDown();
      server.stop(0);
      handlers.shutdownNow();
    }
  }
}
