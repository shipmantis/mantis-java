package com.shipmantis;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.*;
import java.net.InetSocketAddress;
import java.nio.file.*;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.*;
import javax.net.ssl.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60)
class TlsTest {
  private static final String PASSWORD = "test-password";

  private final SSLContext systemTrust = systemDefault();
  private final BlockingQueue<String> requests = new LinkedBlockingQueue<>();
  private HttpsServer server;
  private SSLContext testTrust;

  private static SSLContext systemDefault() {
    try {
      return SSLContext.getDefault();
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  @BeforeEach
  void start(@TempDir Path dir) throws Exception {
    Path store = dir.resolve("server.p12");
    var keytool =
        new ProcessBuilder(
                List.of(
                    Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                    "-genkeypair",
                    "-alias",
                    "server",
                    "-keyalg",
                    "EC",
                    "-dname",
                    "CN=mantis-test",
                    "-ext",
                    "san=ip:127.0.0.1",
                    "-validity",
                    "2",
                    "-storetype",
                    "PKCS12",
                    "-keystore",
                    store.toString(),
                    "-storepass",
                    PASSWORD))
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.DISCARD)
            .start();
    assertEquals(0, keytool.waitFor());
    var keys = KeyStore.getInstance("PKCS12");
    try (var in = Files.newInputStream(store)) {
      keys.load(in, PASSWORD.toCharArray());
    }
    var keyManagers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagers.init(keys, PASSWORD.toCharArray());
    var anchors = KeyStore.getInstance("PKCS12");
    anchors.load(null, null);
    anchors.setCertificateEntry("server", keys.getCertificate("server"));
    var trustManagers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trustManagers.init(anchors);
    testTrust = SSLContext.getInstance("TLS");
    testTrust.init(keyManagers.getKeyManagers(), trustManagers.getTrustManagers(), null);

    server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.setHttpsConfigurator(new HttpsConfigurator(testTrust));
    server.createContext(
        "/",
        x -> {
          try (x) {
            requests.add(x.getRequestURI().getPath());
            x.sendResponseHeaders(200, 2);
            x.getResponseBody().write("{}".getBytes());
          }
        });
    server.start();
  }

  @AfterEach
  void stop() {
    SSLContext.setDefault(systemTrust);
    server.stop(0);
  }

  private Mantis client(String host) {
    return Mantis.builder("https://" + host + ":" + server.getAddress().getPort(), "test-key")
        .build();
  }

  private void assertNothingArrives(Mantis client) throws Exception {
    var refused =
        assertThrows(
            MantisException.class, () -> client.request("GET", "/v1/x", null, Object.class));
    Throwable cause = refused;
    while (cause != null && !(cause instanceof SSLException)) cause = cause.getCause();
    assertNotNull(cause, "Expected a TLS cause");
    var live = client.from("items").live(new Query(), rows -> {}, error -> {});
    assertNull(requests.poll(1500, TimeUnit.MILLISECONDS));
    live.close();
  }

  @Test
  void trustedCertificateServesCallsAndTheLiveSocket() throws Exception {
    SSLContext.setDefault(testTrust);
    try (var client = client("127.0.0.1")) {
      client.request("GET", "/v1/x", null, Object.class);
      assertEquals("/v1/x", requests.poll(5, TimeUnit.SECONDS));
      var live = client.from("items").live(new Query(), rows -> {}, error -> {});
      assertEquals("/v1/live/websocket", requests.poll(5, TimeUnit.SECONDS));
      live.close();
    }
  }

  @Test
  void unknownAuthorityIsRefusedForCallsAndTheLiveSocket() throws Exception {
    try (var client = client("127.0.0.1")) {
      assertNothingArrives(client);
    }
  }

  @Test
  void wrongHostNameIsRefusedForCallsAndTheLiveSocket() throws Exception {
    SSLContext.setDefault(testTrust);
    try (var client = client("localhost")) {
      assertNothingArrives(client);
    }
  }
}
