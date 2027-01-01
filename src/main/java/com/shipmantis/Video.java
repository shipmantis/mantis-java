package com.shipmantis;

import static com.shipmantis.Wire.*;

import com.google.gson.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/** Local ffprobe and ffmpeg operations and HLS package storage. */
public final class Video {
  /** Display dimensions, duration in seconds and audio availability. */
  public record Source(int width, int height, double duration, boolean audio) {}

  /** Adaptive streaming variant. */
  public record Rung(int shortSide, int videoKbps, int audioKbps) {
    /** Playlist directory. */
    public String name() {
      return shortSide + "p";
    }
  }

  /** Local encoding result. */
  public record Transcoded(Path directory, Source source, List<String> rungs) {}

  /** File in a validated package. */
  public record PackageFile(String name, Path path, long size, String contentType) {}

  /** Remote paths and optional public links. */
  public record Uploaded(
      String id,
      String playlist,
      @Nullable String poster,
      @Nullable String publicUrl,
      @Nullable String posterUrl,
      int files,
      long bytes) {}

  private final Mantis client;

  Video(Mantis client) {
    this.client = client;
  }

  private static final List<Rung> LADDER =
      List.of(
          new Rung(1080, 5000, 128),
          new Rung(720, 2800, 128),
          new Rung(480, 1400, 96),
          new Rung(360, 800, 96));
  private static final Map<String, String> TYPES =
      Map.of(
          "m3u8",
          "application/vnd.apple.mpegurl",
          "ts",
          "video/mp2t",
          "m4s",
          "video/iso.segment",
          "mp4",
          "video/mp4",
          "aac",
          "audio/aac",
          "vtt",
          "text/vtt",
          "jpg",
          "image/jpeg",
          "jpeg",
          "image/jpeg",
          "png",
          "image/png",
          "webp",
          "image/webp");
  private static final String MASTER = "master.m3u8";

  /** Selects all fitting variants, falling back to 360p. */
  public static List<Rung> rungsFor(Source source) {
    var fitting =
        LADDER.stream()
            .filter(r -> r.shortSide() <= Math.min(source.width(), source.height()))
            .toList();
    return fitting.isEmpty() ? List.of(LADDER.get(3)) : fitting;
  }

  private static String scale(Source s, Rung r) {
    return "scale=" + (s.width() >= s.height() ? "-2:" + r.shortSide() : r.shortSide() + ":-2");
  }

  private static List<String> args() {
    return new ArrayList<>(List.of("-hide_banner", "-loglevel", "error", "-nostdin", "-y"));
  }

  /** Builds the H.264 HLS arguments without starting a process. */
  public static List<String> transcodeArgs(String input, String dir, Source s) {
    var rungs = rungsFor(s);
    int n = rungs.size();
    var a = args();
    dir = dir.replace('\\', '/');
    StringBuilder filters = new StringBuilder("[0:v]split=" + n);
    var streams = new StringJoiner(" ");
    for (int i = 0; i < n; i++) filters.append("[s" + i + "]");
    for (int i = 0; i < n; i++) {
      filters.append(";[s" + i + "]" + scale(s, rungs.get(i)) + "[v" + i + "]");
      streams.add("v:" + i + (s.audio() ? ",a:" + i : "") + ",name:" + rungs.get(i).name());
    }
    Collections.addAll(a, "-i", input, "-filter_complex", filters.toString());
    for (int i = 0; i < n; i++) {
      Collections.addAll(a, "-map", "[v" + i + "]");
      if (s.audio()) Collections.addAll(a, "-map", "0:a:0");
    }
    Collections.addAll(
        a,
        "-c:v",
        "libx264",
        "-profile:v",
        "main",
        "-preset",
        "fast",
        "-pix_fmt",
        "yuv420p",
        "-sc_threshold",
        "0",
        "-force_key_frames",
        "expr:gte(t,n_forced*2)");
    for (int i = 0; i < n; i++) {
      int k = rungs.get(i).videoKbps();
      Collections.addAll(
          a,
          "-b:v:" + i,
          k + "k",
          "-maxrate:v:" + i,
          Math.round(k * 1.07) + "k",
          "-bufsize:v:" + i,
          Math.round(k * 1.5) + "k");
    }
    if (s.audio()) {
      Collections.addAll(a, "-c:a", "aac", "-ac", "2", "-ar", "48000");
      for (int i = 0; i < n; i++)
        Collections.addAll(a, "-b:a:" + i, rungs.get(i).audioKbps() + "k");
    }
    Collections.addAll(
        a,
        "-f",
        "hls",
        "-hls_time",
        "6",
        "-hls_playlist_type",
        "vod",
        "-hls_flags",
        "independent_segments",
        "-hls_segment_type",
        "mpegts",
        "-hls_segment_filename",
        dir + "/%v/seg_%05d.ts",
        "-master_pl_name",
        MASTER,
        "-var_stream_map",
        streams.toString(),
        dir + "/%v/index.m3u8");
    return a;
  }

  /** Builds single-frame poster arguments. */
  public static List<String> posterArgs(String input, String dir, Source s) {
    var a = args();
    Collections.addAll(
        a,
        "-ss",
        s.duration() > 2 ? "1" : "0",
        "-i",
        input,
        "-frames:v",
        "1",
        "-vf",
        scale(s, rungsFor(s).get(0)),
        "-q:v",
        "3",
        dir.replace('\\', '/') + "/poster.jpg");
    return a;
  }

  private static void kill(Process proc) {
    proc.descendants().forEach(ProcessHandle::destroyForcibly);
    proc.destroyForcibly();
  }

  private String run(
      String tool, List<String> args, @Nullable Consumer<String> line, boolean collectStdout)
      throws Exception {
    var command = new ArrayList<String>();
    command.add(tool);
    command.addAll(args);
    Process proc = new ProcessBuilder(command).start();
    Future<String> outTask =
        client.workers.submit(() -> {
          try (var in = proc.inputReader(StandardCharsets.UTF_8)) {
            StringBuilder result = new StringBuilder();
            String value;
            while ((value = in.readLine()) != null) {
              if (line != null) line.accept(value);
              if (collectStdout) result.append(value).append('\n');
            }
            return result.toString();
          } catch (Throwable t) {
            kill(proc);
            if (t instanceof Error err) throw err;
            throw (Exception) t;
          }
        });
    Future<String> errTask =
        client.workers.submit(() -> {
          try (var err = proc.errorReader(StandardCharsets.UTF_8)) {
            StringBuilder tail = new StringBuilder();
            char[] buffer = new char[4096];
            int n;
            while ((n = err.read(buffer)) >= 0) {
              tail.append(buffer, 0, n);
              if (tail.length() > 16_384) tail.delete(0, tail.length() - 8192);
            }
            return tail.toString();
          }
        });
    try {
      int code = proc.waitFor();
      String stdout = outTask.get();
      String stderr = errTask.get();
      if (code != 0) {
        String cleaned = client.clean(stderr.trim(), "");
        if (cleaned.length() > 2000) cleaned = cleaned.substring(cleaned.length() - 2000);
        throw new IOException(
            cleaned.isEmpty()
                ? "Video tool failed with code " + code
                : "Video tool failed with code " + code + ": " + cleaned);
      }
      return stdout;
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception cause) throw cause;
      if (e.getCause() instanceof Error err) throw err;
      throw e;
    } finally {
      if (proc.isAlive()) kill(proc);
      outTask.cancel(true);
      errTask.cancel(true);
    }
  }

  private static double number(String value) {
    try {
      return Double.parseDouble(value);
    } catch (NumberFormatException unavailable) {
      return 0;
    }
  }

  private Source probeNow(Path input, String ffprobe) throws Exception {
    String raw =
        run(
            ffprobe,
            List.of(
                "-v",
                "error",
                "-print_format",
                "json",
                "-show_format",
                "-show_streams",
                input.toString()),
            null,
            true);
    var info = JSON.fromJson(raw, JsonObject.class);
    JsonObject video = null;
    boolean audio = false;
    for (var element : info.getAsJsonArray("streams")) {
      var stream = element.getAsJsonObject();
      String type = text(stream, "codec_type", "");
      if (type.equals("video") && video == null) video = stream;
      if (type.equals("audio")) audio = true;
    }
    if (video == null) throw new IOException("No video stream");
    int w = video.get("width").getAsInt(), h = video.get("height").getAsInt();
    double rotation =
        video.has("tags") ? number(text(video.getAsJsonObject("tags"), "rotate", "0")) : 0;
    if (video.has("side_data_list"))
      for (var entry : video.getAsJsonArray("side_data_list"))
        if (entry.getAsJsonObject().has("rotation")) {
          rotation = entry.getAsJsonObject().get("rotation").getAsDouble();
          break;
        }
    boolean turned = Math.abs(rotation) % 180 == 90;
    String duration = text(video, "duration", "0");
    if (info.has("format")) duration = text(info.getAsJsonObject("format"), "duration", duration);
    return new Source(turned ? h : w, turned ? w : h, number(duration), audio);
  }

  /** Probes display rotation, duration and audio. */
  public Source probe(Path input, String ffprobe) {
    return Mantis.await(probeAsync(input, ffprobe));
  }

  /** Probes display rotation, duration and audio. Returns a cancellable future. */
  public CompletableFuture<Source> probeAsync(Path input, String ffprobe) {
    return client.async(() -> probeNow(input, ffprobe));
  }

  /** Encodes the ladder and poster using caller-supplied tools. */
  public Transcoded transcode(
      Path input, Path dir, String ffmpeg, String ffprobe, @Nullable DoubleConsumer progress) {
    return Mantis.await(transcodeAsync(input, dir, ffmpeg, ffprobe, progress));
  }

  /** Encodes the ladder and poster using caller-supplied tools. Returns a cancellable future. */
  public CompletableFuture<Transcoded> transcodeAsync(
      Path input, Path dir, String ffmpeg, String ffprobe, @Nullable DoubleConsumer progress) {
    return client.async(() -> {
      Source source = probeNow(input, ffprobe);
      var names = rungsFor(source).stream().map(Rung::name).toList();
      for (String name : names) Files.createDirectories(dir.resolve(name));
      var args = new ArrayList<String>();
      if (progress != null && source.duration() > 0)
        Collections.addAll(args, "-progress", "pipe:1", "-nostats");
      args.addAll(transcodeArgs(input.toString(), dir.toString(), source));
      run(
          ffmpeg,
          args,
          progress == null
              ? null
              : line -> {
                if (line.startsWith("out_time_us=") && source.duration() > 0)
                  progress.accept(
                      Math.min(
                          1,
                          Math.max(0, number(line.substring(12)) / 1000000 / source.duration())));
              },
          false);
      run(ffmpeg, posterArgs(input.toString(), dir.toString(), source), null, false);
      if (progress != null) progress.accept(1);
      return new Transcoded(dir, source, names);
    });
  }

  private static final Pattern URI_ATTRIBUTE = Pattern.compile("URI=\"([^\"]*)\"");

  private static boolean valid(String name) {
    return name.matches("[A-Za-z0-9._-]+") && !name.equals(".") && !name.equals("..");
  }

  /** Checks file types and playlist references before upload. */
  public List<PackageFile> readPackage(Path dir) {
    return Mantis.await(readPackageAsync(dir));
  }

  /** Checks file types and playlist references before upload. Returns a cancellable future. */
  public CompletableFuture<List<PackageFile>> readPackageAsync(Path dir) {
    return client.async(() -> {
      var files = new TreeMap<String, PackageFile>();
      try (var walk = Files.walk(dir)) {
        for (Path file : walk.toList()) {
          if (Files.isSymbolicLink(file)) throw new IOException("Unexpected symbolic link");
          if (!Files.isRegularFile(file)) continue;
          var relative = dir.relativize(file);
          for (var part : relative)
            if (!valid(part.toString())) throw new IOException("Invalid package filename");
          String name = relative.toString().replace('\\', '/');
          String type =
              TYPES.get(name.substring(name.lastIndexOf('.') + 1).toLowerCase(Locale.ROOT));
          if (type == null) throw new IOException("Unsupported package file: " + name);
          files.put(name, new PackageFile(name, file, Files.size(file), type));
        }
      }
      if (!files.containsKey(MASTER)) throw new IOException("Missing master playlist");
      for (var file : files.values())
        if (file.name().endsWith(".m3u8")) {
          for (String raw : Files.readAllLines(file.path())) {
            String ref = raw.trim();
            if (ref.isEmpty() || ref.matches("#EXT-X-(SESSION-)?KEY:.*")) continue;
            if (ref.startsWith("#")) {
              var match = URI_ATTRIBUTE.matcher(ref);
              if (!match.find()) continue;
              ref = match.group(1);
            }
            if (ref.contains(":")
                || ref.startsWith("/")
                || ref.contains("\\")
                || !files.containsKey(
                    Path.of(file.name())
                        .resolveSibling(ref)
                        .normalize()
                        .toString()
                        .replace('\\', '/'))) throw new IOException("Invalid playlist reference");
          }
        }
      return List.copyOf(files.values());
    });
  }

  private static boolean isSegment(PackageFile file) {
    return !file.name().endsWith(".m3u8")
        && !file.contentType().startsWith("image/")
        && !file.contentType().equals("text/vtt");
  }

  private void uploadAll(List<PackageFile> batch, Consumer<PackageFile> send) throws Exception {
    if (batch.isEmpty()) return;
    int workers = Math.min(4, batch.size());
    var next = new AtomicInteger();
    var failure = new AtomicReference<@Nullable Throwable>();
    List<Future<?>> tasks = new ArrayList<>(workers);
    for (int w = 0; w < workers; w++) {
      tasks.add(
          client.workers.submit(() -> {
            while (failure.get() == null) {
              int idx = next.getAndIncrement();
              if (idx >= batch.size()) break;
              try {
                send.accept(batch.get(idx));
              } catch (Throwable t) {
                failure.compareAndSet(null, t);
                break;
              }
            }
          }));
    }
    try {
      for (Future<?> task : tasks) task.get();
    } catch (InterruptedException e) {
      tasks.forEach(t -> t.cancel(true));
      Thread.currentThread().interrupt();
      throw e;
    }
    Throwable failed = failure.get();
    if (failed != null) {
      if (failed instanceof RuntimeException r) throw r;
      if (failed instanceof Error err) throw err;
      throw client.failure(failed, "");
    }
  }

  /** Uploads the master last and rolls back completed files on failure. */
  public Uploaded upload(
      Path dir,
      String folder,
      @Nullable String name,
      @Nullable BiConsumer<Integer, Integer> progress) {
    return Mantis.await(uploadAsync(dir, folder, name, progress));
  }

  /**
   * Uploads the master last and rolls back completed files on failure. Returns a cancellable
   * future.
   */
  public CompletableFuture<Uploaded> uploadAsync(
      Path dir,
      String folder,
      @Nullable String name,
      @Nullable BiConsumer<Integer, Integer> progress) {
    return client.async(() -> {
      String slug = name == null ? UUID.randomUUID().toString() : name;
      if (!valid(slug)) throw new IllegalArgumentException("Invalid video id");
      String id = folder + "/" + slug;
      var files = readPackage(dir);
      PackageFile master =
          files.stream().filter(f -> f.name().equals(MASTER)).findFirst().orElseThrow();
      String poster =
          files.stream()
              .filter(f -> !f.name().contains("/") && f.contentType().startsWith("image/"))
              .map(PackageFile::name)
              .findFirst()
              .orElse(null);
      var rest = files.stream().filter(f -> f != master).toList();
      var step1 = rest.stream().filter(f -> !isSegment(f)).toList();
      var step2 = rest.stream().filter(Video::isSegment).toList();

      Object progressLock = new Object();
      Set<String> possiblyStored = new LinkedHashSet<>();
      Map<String, @Nullable String> links = new HashMap<>();
      long totalBytes = files.stream().mapToLong(PackageFile::size).sum();

      Consumer<PackageFile> send =
          file -> {
            synchronized (progressLock) {
              possiblyStored.add(file.name());
            }
            Storage.StoredFile stored;
            try {
              stored =
                  client.storage().upload(id + "/" + file.name(), file.path(), file.contentType());
            } catch (MantisException refused) {
              if (refused.status() != 0)
                synchronized (progressLock) {
                  possiblyStored.remove(file.name());
                }
              throw refused;
            }
            synchronized (progressLock) {
              links.put(file.name(), stored.publicUrl());
              if (progress != null) progress.accept(links.size(), files.size());
            }
          };

      try {
        uploadAll(step1, send);
        uploadAll(step2, send);
        send.accept(master);
      } catch (Throwable e) {
        boolean interrupted = Thread.interrupted();
        try {
          List<String> toRemove;
          synchronized (progressLock) {
            toRemove = List.copyOf(possiblyStored);
          }
          for (String path : toRemove) {
            try {
              client.storage().remove(id + "/" + path);
            } catch (RuntimeException cleanup) {
              boolean neverStored = cleanup instanceof MantisException m && m.status() == 404;
              if (!neverStored) e.addSuppressed(cleanup);
            }
          }
        } finally {
          if (interrupted) Thread.currentThread().interrupt();
        }
        if (e instanceof Exception ex) throw ex;
        if (e instanceof Error err) throw err;
        throw client.failure(e, "");
      }
      return new Uploaded(
          id,
          id + "/" + MASTER,
          poster == null ? null : id + "/" + poster,
          links.get(MASTER),
          poster == null ? null : links.get(poster),
          files.size(),
          totalBytes);
    });
  }
}
