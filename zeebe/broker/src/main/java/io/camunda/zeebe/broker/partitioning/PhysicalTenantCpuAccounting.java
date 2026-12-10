/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.broker.partitioning;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.atomix.cluster.MemberId;
import io.camunda.zeebe.broker.partitioning.PhysicalTenantActorSchedulers.PoolListener;
import io.camunda.zeebe.broker.partitioning.PhysicalTenantActorSchedulers.TenantScheduler;
import io.camunda.zeebe.dynamic.config.ClusterConfigurationUpdateNotifier.ClusterConfigurationUpdateListener;
import io.camunda.zeebe.dynamic.config.state.CurrentClusterConfiguration;
import io.camunda.zeebe.scheduler.cpu.CpuBudgetMetrics;
import io.camunda.zeebe.scheduler.cpu.CpuBudgetMetrics.PoolMetrics;
import io.camunda.zeebe.scheduler.cpu.CpuUsage;
import io.camunda.zeebe.scheduler.cpu.ThreadGroupCpuSampler;
import io.camunda.zeebe.scheduler.cpu.ThreadGroupCpuSampler.Registration;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.jspecify.annotations.Nullable;

/**
 * Charges the CPU use of each active tenant pool to that tenant's local replica budget.
 *
 * <p>The accounting monitor serializes bookkeeping and snapshot publication. Pool lookup,
 * publication, and metric registry reconciliation do not acquire another monitor inside the
 * accounting monitor. Sampler shutdown and metric removal run outside the accounting monitor.
 */
public final class PhysicalTenantCpuAccounting
    implements ClusterConfigurationUpdateListener, PoolListener, AutoCloseable {

  private static final Duration MAX_REPAY_TIME = Duration.ofSeconds(1);
  private static final Map<String, PoolMetrics> EMPTY_METRICS = Map.of();

  private final MemberId localMember;
  private final Map<String, Double> shares;
  private final ThreadGroupCpuSampler sampler;
  private final PhysicalTenantActorSchedulers schedulers;
  private final CpuBudgetMetrics metrics;
  private final AtomicBoolean reconcilingMetrics = new AtomicBoolean();
  private volatile Map<String, PoolMetrics> desiredMetrics = EMPTY_METRICS;
  private volatile Map<String, PoolMetrics> appliedMetrics = EMPTY_METRICS;

  @GuardedBy("this")
  private final Map<String, TenantScheduler> pools = new HashMap<>();

  @GuardedBy("this")
  private final Map<String, Registration> desired = new HashMap<>();

  @GuardedBy("this")
  private final Map<String, PoolMetrics> poolMetrics = new HashMap<>();

  @GuardedBy("this")
  private long generation;

  @GuardedBy("this")
  private Map<String, Integer> localReplicaCounts;

  @GuardedBy("this")
  private boolean closed;

  public PhysicalTenantCpuAccounting(
      final MemberId localMember,
      final Map<String, Double> shares,
      final CurrentClusterConfiguration initialConfiguration,
      final PhysicalTenantActorSchedulers schedulers,
      final Duration samplePeriod,
      final MeterRegistry meterRegistry) {
    this(
        localMember,
        shares,
        initialConfiguration,
        schedulers,
        new ThreadGroupCpuSampler(samplePeriod, MAX_REPAY_TIME),
        new CpuBudgetMetrics(meterRegistry));
  }

  PhysicalTenantCpuAccounting(
      final MemberId localMember,
      final Map<String, Double> shares,
      final CurrentClusterConfiguration initialConfiguration,
      final PhysicalTenantActorSchedulers schedulers,
      final ThreadGroupCpuSampler sampler,
      final CpuBudgetMetrics metrics) {
    this.localMember = localMember;
    this.shares = Map.copyOf(shares);
    this.sampler = sampler;
    this.schedulers = schedulers;
    this.metrics = metrics;
    localReplicaCounts = initialConfiguration.partitionCountsByTenant(localMember);
  }

  public void start() {
    sampler.start();
  }

  @Override
  public void onPoolChanged(final String physicalTenantId) {
    final boolean shouldReconcile;
    synchronized (this) {
      if (closed || !shares.containsKey(physicalTenantId)) {
        return;
      }
      // Notifications can arrive out of order; read the current pool under the accounting lock.
      final var pool = schedulers.activePool(physicalTenantId).orElse(null);
      final var previous =
          pool == null ? pools.remove(physicalTenantId) : pools.put(physicalTenantId, pool);
      if (pool == previous) {
        return;
      }
      shouldReconcile = updateRegistration(physicalTenantId, pool);
      sampler.publishRegistrations(Map.copyOf(desired));
      if (shouldReconcile) {
        desiredMetrics = poolMetrics.isEmpty() ? EMPTY_METRICS : Map.copyOf(poolMetrics);
      }
    }
    if (shouldReconcile) {
      reconcileMetrics();
    }
  }

  /** The topology actor serializes the initial replay and subsequent updates. */
  @Override
  public void onClusterConfigurationUpdated(final CurrentClusterConfiguration configuration) {
    boolean shouldReconcile = false;
    synchronized (this) {
      if (closed) {
        return;
      }
      localReplicaCounts = configuration.partitionCountsByTenant(localMember);
      for (final var entry : pools.entrySet()) {
        shouldReconcile |= updateRegistration(entry.getKey(), entry.getValue());
      }
      sampler.publishRegistrations(Map.copyOf(desired));
      if (shouldReconcile) {
        desiredMetrics = poolMetrics.isEmpty() ? EMPTY_METRICS : Map.copyOf(poolMetrics);
      }
    }
    if (shouldReconcile) {
      reconcileMetrics();
    }
  }

  /** Returns the latest sample, or empty when the tenant does not have a sampled local pool. */
  Optional<CpuUsage> usage(final String physicalTenantId) {
    return sampler.usage(physicalTenantId);
  }

  @Override
  public void close() {
    synchronized (this) {
      closed = true;
      pools.clear();
      desired.clear();
      poolMetrics.clear();
      desiredMetrics = EMPTY_METRICS;
    }
    sampler.close();
    while (appliedMetrics != EMPTY_METRICS) {
      reconcileMetrics();
      if (appliedMetrics != EMPTY_METRICS) {
        Thread.onSpinWait();
      }
    }
  }

  @GuardedBy("this")
  private boolean updateRegistration(final String id, final @Nullable TenantScheduler pool) {
    final int replicas = localReplicaCounts.getOrDefault(id, 0);
    if (pool == null || replicas == 0) {
      desired.remove(id);
      return poolMetrics.remove(id) != null;
    }
    final double cpus = replicas * shares.get(id);
    var tenantMetrics = poolMetrics.get(id);
    final boolean added = tenantMetrics == null;
    if (added) {
      tenantMetrics = new PoolMetrics();
      poolMetrics.put(id, tenantMetrics);
    }
    tenantMetrics.setLimitCpus(cpus);

    final var previous = desired.get(id);
    // Preserve the baseline on quota changes, but distinguish a pool that went through zero
    // replicas even if the sampler receives the next positive quota before the removal. Each pool
    // creates its own group and gate, so the group identifies the pool.
    final long registrationGeneration =
        previous != null && previous.group() == pool.threadGroup()
            ? previous.generation()
            : ++generation;
    desired.put(
        id,
        new Registration(
            pool.threadGroup(),
            cpus,
            registrationGeneration,
            pool.scheduler().cpuBudgetGate(),
            tenantMetrics));
    return added;
  }

  private void reconcileMetrics() {
    while (reconcilingMetrics.compareAndSet(false, true)) {
      try {
        final var target = desiredMetrics;
        if (target != appliedMetrics) {
          metrics.reconcile(target);
          appliedMetrics = target;
        }
      } finally {
        reconcilingMetrics.set(false);
      }
      if (desiredMetrics == appliedMetrics) {
        break;
      }
    }
  }
}
