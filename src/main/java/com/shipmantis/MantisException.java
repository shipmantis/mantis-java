package com.shipmantis;

import java.util.List;

/** A refused operation, or a local failure with status zero. */
public class MantisException extends RuntimeException {
  private static final long serialVersionUID = 1;
  private final int status;
  private final String[] reasons;

  MantisException(int status, String detail, List<String> reasons) {
    super(detail);
    this.status = status;
    this.reasons = reasons.toArray(String[]::new);
  }

  MantisException(String detail, Throwable cause) {
    super(detail, cause);
    status = 0;
    reasons = new String[0];
  }

  /** Returns the HTTP or channel status. */
  public int status() {
    return status;
  }

  /** Returns the redacted explanation. */
  public String detail() {
    return getMessage();
  }

  /** Returns individual validation failures. */
  public List<String> reasons() {
    return List.of(reasons);
  }
}
