package com.shipmantis;

/** Stops receiving updates when closed. */
@FunctionalInterface
public interface Subscription extends AutoCloseable {
  /** Unsubscribes. Repeated calls are harmless. */
  @Override
  void close();
}
