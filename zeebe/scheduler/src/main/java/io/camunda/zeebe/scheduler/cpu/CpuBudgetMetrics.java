/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.scheduler.cpu;

import static java.util.Objects.requireNonNull;

import io.camunda.zeebe.scheduler.cpu.ThreadGroupCpuSampler.SampleRecorder;
import io.camunda.zeebe.util.micrometer.PartitionKeyNames;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages Micrometer meters for per-physical-tenant CPU budgets without adding any locks or
 * registry calls to the actor dispatch or sampling hot paths.
 *
 * <p>Each active tenant gets a lock-free {@link PoolMetrics} instance updated once per sample
 * period on the sampler thread via atomic counters and read lock-freely on metric scrapes. Meter
 * registration and removal are reconciled separately on lifecycle changes and must be serialized by
 * the caller (outside any accounting or sampler monitor).
 */
public final class CpuBudgetMetrics {

  private static final double NANOS_TO_SECONDS = 1e-9;

  private final MeterRegistry registry;
  private final Map<String, RegisteredPool> registered = new HashMap<>();

  public CpuBudgetMetrics(final MeterRegistry registry) {
    this.registry = requireNonNull(registry, "registry");
  }

  /**
   * Reconciles the registered Micrometer meters with the given desired tenant pool metrics. Must be
   * called by at most one thread at a time, without holding external locks.
   */
  public void reconcile(final Map<String, PoolMetrics> desired) {
    final var iterator = registered.entrySet().iterator();
    while (iterator.hasNext()) {
      final var entry = iterator.next();
      if (desired.get(entry.getKey()) != entry.getValue().metrics()) {
        removeMeters(entry.getValue().meters());
        iterator.remove();
      }
    }

    desired.forEach(
        (tenantId, poolMetrics) -> {
          if (!registered.containsKey(tenantId)) {
            registered.put(
                tenantId, new RegisteredPool(poolMetrics, registerMeters(tenantId, poolMetrics)));
          }
        });
  }

  private List<Meter> registerMeters(final String tenantId, final PoolMetrics poolMetrics) {
    final String tagKey = PartitionKeyNames.PHYSICAL_TENANT.asString();
    return List.of(
        FunctionCounter.builder(
                CpuBudgetMetricsDoc.USED.getName(), poolMetrics, PoolMetrics::usedSeconds)
            .description(CpuBudgetMetricsDoc.USED.getDescription())
            .baseUnit(CpuBudgetMetricsDoc.USED.getBaseUnit())
            .tag(tagKey, tenantId)
            .register(registry),
        Gauge.builder(CpuBudgetMetricsDoc.LIMIT.getName(), poolMetrics, PoolMetrics::limitCpus)
            .description(CpuBudgetMetricsDoc.LIMIT.getDescription())
            .baseUnit(CpuBudgetMetricsDoc.LIMIT.getBaseUnit())
            .tag(tagKey, tenantId)
            .register(registry),
        FunctionCounter.builder(
                CpuBudgetMetricsDoc.DEBT.getName(), poolMetrics, PoolMetrics::debtSeconds)
            .description(CpuBudgetMetricsDoc.DEBT.getDescription())
            .baseUnit(CpuBudgetMetricsDoc.DEBT.getBaseUnit())
            .tag(tagKey, tenantId)
            .register(registry),
        FunctionCounter.builder(
                CpuBudgetMetricsDoc.BLOCKED.getName(), poolMetrics, PoolMetrics::blockedSeconds)
            .description(CpuBudgetMetricsDoc.BLOCKED.getDescription())
            .baseUnit(CpuBudgetMetricsDoc.BLOCKED.getBaseUnit())
            .tag(tagKey, tenantId)
            .register(registry),
        FunctionCounter.builder(
                CpuBudgetMetricsDoc.PERIODS.getName(), poolMetrics, PoolMetrics::periods)
            .description(CpuBudgetMetricsDoc.PERIODS.getDescription())
            .tag(tagKey, tenantId)
            .register(registry),
        FunctionCounter.builder(
                CpuBudgetMetricsDoc.BLOCKED_PERIODS.getName(),
                poolMetrics,
                PoolMetrics::blockedPeriods)
            .description(CpuBudgetMetricsDoc.BLOCKED_PERIODS.getDescription())
            .tag(tagKey, tenantId)
            .register(registry));
  }

  private void removeMeters(final List<Meter> meters) {
    meters.forEach(registry::remove);
  }

  private record RegisteredPool(PoolMetrics metrics, List<Meter> meters) {}

  /**
   * Lock-free per-pool counters updated once per sample period on the sampler thread and read
   * without locking during scrapes.
   */
  public static final class PoolMetrics implements SampleRecorder {
    private final AtomicLong usedNanos = new AtomicLong();
    private final AtomicLong debtNanos = new AtomicLong();
    private final AtomicLong blockedNanos = new AtomicLong();
    private final AtomicLong periods = new AtomicLong();
    private final AtomicLong blockedPeriods = new AtomicLong();
    private final AtomicLong limitBits = new AtomicLong();

    @Override
    public void record(
        final long usedNanos,
        final long generatedDebtNanos,
        final long blockedNanos,
        final boolean blocked) {
      periods.incrementAndGet();
      if (usedNanos > 0) {
        this.usedNanos.addAndGet(usedNanos);
      }
      if (generatedDebtNanos > 0) {
        debtNanos.addAndGet(generatedDebtNanos);
      }
      if (blocked) {
        blockedPeriods.incrementAndGet();
        if (blockedNanos > 0) {
          this.blockedNanos.addAndGet(blockedNanos);
        }
      }
    }

    public void setLimitCpus(final double cpus) {
      limitBits.set(Double.doubleToRawLongBits(cpus));
    }

    double usedSeconds() {
      return usedNanos.get() * NANOS_TO_SECONDS;
    }

    double debtSeconds() {
      return debtNanos.get() * NANOS_TO_SECONDS;
    }

    double blockedSeconds() {
      return blockedNanos.get() * NANOS_TO_SECONDS;
    }

    double periods() {
      return periods.get();
    }

    double blockedPeriods() {
      return blockedPeriods.get();
    }

    double limitCpus() {
      return Double.longBitsToDouble(limitBits.get());
    }
  }
}
