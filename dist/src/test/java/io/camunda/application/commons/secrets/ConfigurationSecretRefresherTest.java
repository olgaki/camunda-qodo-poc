/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.application.commons.secrets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.camunda.application.commons.secrets.ConfigurationSecretRefresher.TenantRefresh;
import io.camunda.application.commons.secrets.ConfigurationSecretResolver.TenantReferences;
import io.camunda.configuration.Camunda;
import io.camunda.configuration.ConfigurationSecretReference;
import io.camunda.secretstore.SecretResolutionResult;
import io.camunda.secretstore.SecretResolutionResult.Resolved;
import io.camunda.secretstore.SecretStore;
import io.camunda.secretstore.refresh.RefreshableClient;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class ConfigurationSecretRefresherTest {

  private static final Duration RETRY_DELAY = Duration.ofMillis(10);
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  @Test
  void shouldRunAgainAfterARunThrowsAnError() {
    // given
    final var runs = new AtomicInteger();
    final Supplier<Duration> run =
        () -> {
          if (runs.incrementAndGet() == 1) {
            throw new LinkageError("missing driver");
          }
          return Duration.ofHours(1);
        };

    // when
    try (var refresher =
        new ConfigurationSecretRefresher(
            Map.of("tenanta", new TenantRefresh(Duration.ZERO, run)),
            RETRY_DELAY,
            InstantSource.system())) {

      // then
      await().atMost(TIMEOUT).untilAsserted(() -> assertThat(runs).hasValue(2));
    }
  }

  @Test
  void shouldTimeTheNextRunFromTheStartOfTheLastOne() {
    // given
    final var now = new AtomicReference<>(Instant.EPOCH);
    final var runs = new AtomicInteger();
    final Supplier<Duration> run =
        () -> {
          if (runs.incrementAndGet() == 1) {
            now.updateAndGet(instant -> instant.plus(Duration.ofHours(1)));
          }
          return Duration.ofHours(1);
        };

    // when
    try (var refresher =
        new ConfigurationSecretRefresher(
            Map.of("tenanta", new TenantRefresh(Duration.ZERO, run)), RETRY_DELAY, now::get)) {

      // then
      await().atMost(TIMEOUT).untilAsserted(() -> assertThat(runs).hasValue(2));
    }
  }

  @Test
  void shouldInterruptARunningRefreshWhenClosed() throws Exception {
    // given
    final var started = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final var interrupted = new CompletableFuture<Void>();
    final Supplier<Duration> run =
        () -> {
          started.countDown();
          try {
            release.await();
          } catch (final InterruptedException e) {
            interrupted.complete(null);
          }
          return Duration.ofHours(1);
        };
    final var refresher =
        new ConfigurationSecretRefresher(
            Map.of("tenanta", new TenantRefresh(Duration.ZERO, run)),
            RETRY_DELAY,
            InstantSource.system());

    try {
      assertThat(started.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).isTrue();

      // when
      refresher.close();

      // then
      interrupted.get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    } finally {
      refresher.close();
      release.countDown();
    }
  }

  @Test
  void shouldReadTheReferencesOfTheRootConfigurationFromTheStoreOfTheDefaultTenant() {
    // given
    final var defaultStore = new FakeStore(Map.of("license", "new-license"));
    final var tenantStore = new FakeStore(Map.of("license", "tenant-license"));
    final var references = new ConfigurationReferences();
    references.put(
        "tenanta",
        new TenantReferences(
            Map.of(), Map.of("license.key", new ConfigurationSecretReference("license"))));
    final var camunda = new Camunda();
    camunda.getLicense().setKey("old-license");
    final var clients = new RefreshableClients();
    final var client = new RecordingClient(Set.of("license.key"));
    clients.register("tenanta", client);

    try (var stores =
        new ConfigurationSecretStores(
            (tenantId, secrets) -> "default".equals(tenantId) ? defaultStore : tenantStore)) {
      stores.put("default", camunda.getSecrets());
      stores.put("tenanta", camunda.getSecrets());
      final var refresh =
          ConfigurationSecretRefresher.tenantRefresh(
              "tenanta", camunda, Duration.ofMinutes(5), stores, references, clients);

      // when
      refresh.run();

      // then
      assertThat(client.refreshes).containsExactly(Map.of("license.key", "new-license"));
    }
  }

  private static final class FakeStore implements SecretStore {

    private final Map<String, String> values;

    private FakeStore(final Map<String, String> values) {
      this.values = values;
    }

    @Override
    public Map<String, SecretResolutionResult> resolve(final Set<String> names) {
      final Map<String, SecretResolutionResult> results = new HashMap<>();
      names.forEach(name -> results.put(name, new Resolved(values.get(name))));
      return results;
    }

    @Override
    public List<String> list() {
      return List.copyOf(values.keySet());
    }
  }

  private static final class RecordingClient implements RefreshableClient {

    private final Set<String> properties;
    private final List<Map<String, String>> refreshes = new CopyOnWriteArrayList<>();

    private RecordingClient(final Set<String> properties) {
      this.properties = properties;
    }

    @Override
    public String name() {
      return "recording";
    }

    @Override
    public Set<String> properties() {
      return properties;
    }

    @Override
    public void refresh(final Map<String, String> values) {
      refreshes.add(values);
    }
  }
}
