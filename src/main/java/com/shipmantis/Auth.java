package com.shipmantis;

import static com.shipmantis.Wire.JSON;

import java.util.Map;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/** Built-in Mantis authentication and in-memory session storage. */
public final class Auth {
  /** Project user profile. */
  public record User(
      String id,
      String email,
      String role,
      Map<String, Object> metadata,
      @Nullable String verifiedAt,
      String createdAt) {}

  /** Credentials returned after authentication. */
  public record Session(User user, String token, String expiresAt) {
    @Override
    public String toString() {
      return "Session[expiresAt=" + expiresAt + "]";
    }
  }

  /** Code delivery receipt. The code is returned only in development. */
  public record Code(boolean sent, String expiresAt, @Nullable String code) {
    @Override
    public String toString() {
      return "Code[sent=" + sent + "]";
    }
  }

  private final Mantis client;
  private final CopyOnWriteArraySet<Consumer<@Nullable User>> listeners =
      new CopyOnWriteArraySet<>();
  private volatile @Nullable String token;

  Auth(Mantis client) {
    this.client = client;
  }

  /** Returns the locally stored token. */
  public @Nullable String getToken() {
    return token;
  }

  /** Replaces or clears the local session. */
  public void setToken(@Nullable String value) {
    token = value;
    if (value == null) listeners.forEach(l -> l.accept(null));
  }

  /** Observes sign-in and sign-out. */
  public Subscription onAuthChange(Consumer<@Nullable User> listener) {
    listeners.add(listener);
    return () -> listeners.remove(listener);
  }

  private Session session(String path, Object data) throws Exception {
    Session result = JSON.fromJson(client.post("/v1/auth/" + path, data), Session.class);
    token = java.util.Objects.requireNonNull(result.token());
    listeners.forEach(l -> l.accept(result.user()));
    return result;
  }

  /** Creates an account without metadata and saves its session. */
  public Session signUp(String email, String password) {
    return signUp(email, password, Map.of());
  }

  /** Creates an account without metadata and saves its session. Returns a cancellable future. */
  public CompletableFuture<Session> signUpAsync(String email, String password) {
    return signUpAsync(email, password, Map.of());
  }

  /** Creates an account and saves its session. */
  public Session signUp(String email, String password, Map<String, ?> metadata) {
    return Mantis.await(signUpAsync(email, password, metadata));
  }

  /** Creates an account and saves its session. Returns a cancellable future. */
  public CompletableFuture<Session> signUpAsync(
      String email, String password, Map<String, ?> metadata) {
    return client.async(() -> {
      return session("signup", Map.of("email", email, "password", password, "metadata", metadata));
    });
  }

  /** Signs in with a password. */
  public Session signIn(String email, String password) {
    return Mantis.await(signInAsync(email, password));
  }

  /** Signs in with a password. Returns a cancellable future. */
  public CompletableFuture<Session> signInAsync(String email, String password) {
    return client.async(() -> {
      return session("signin", Map.of("email", email, "password", password));
    });
  }

  /** Requests an email code. */
  public Code sendCode(String email) {
    return Mantis.await(sendCodeAsync(email));
  }

  /** Requests an email code. Returns a cancellable future. */
  public CompletableFuture<Code> sendCodeAsync(String email) {
    return client.async(() -> {
      return JSON.fromJson(client.post("/v1/auth/email-code", Map.of("email", email)), Code.class);
    });
  }

  /** Exchanges an email code for a session. */
  public Session verifyCode(String email, String code) {
    return Mantis.await(verifyCodeAsync(email, code));
  }

  /** Exchanges an email code for a session. Returns a cancellable future. */
  public CompletableFuture<Session> verifyCodeAsync(String email, String code) {
    return client.async(() -> {
      return session("verify", Map.of("email", email, "code", code));
    });
  }

  /** Reads the current profile. */
  public User me() {
    return Mantis.await(meAsync());
  }

  /** Reads the current profile. Returns a cancellable future. */
  public CompletableFuture<User> meAsync() {
    return client.async(() -> {
      return JSON.fromJson(
          client.send("GET", "/v1/auth/me", null).getAsJsonObject().get("user"), User.class);
    });
  }

  /** Clears the local token even when revocation fails. */
  public void signOut() {
    Mantis.await(signOutAsync());
  }

  /** Clears the local token even when revocation fails. Returns a cancellable future. */
  public CompletableFuture<Void> signOutAsync() {
    return client.async(() -> {
      try {
        client.send("POST", "/v1/auth/signout", null);
      } finally {
        setToken(null);
      }
      return null;
    });
  }
}
