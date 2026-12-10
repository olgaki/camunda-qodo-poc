/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.broker.system.partitions.impl.steps;

import io.atomix.raft.RaftServer.Role;
import io.camunda.zeebe.backup.api.BackupStore;
import io.camunda.zeebe.backup.common.BackupCompressor;
import io.camunda.zeebe.backup.common.BackupReadRateLimiter;
import io.camunda.zeebe.backup.metrics.MeteredObjectStore;
import io.camunda.zeebe.backup.processing.state.DbCheckpointState;
import io.camunda.zeebe.backup.upload.BackupFormatGate;
import io.camunda.zeebe.backup.upload.DeterministicHistorySupplier;
import io.camunda.zeebe.backup.upload.HistorySupplier;
import io.camunda.zeebe.backup.upload.LogUploadMetrics;
import io.camunda.zeebe.backup.upload.LogUploader;
import io.camunda.zeebe.backup.upload.SnapshotArchive;
import io.camunda.zeebe.backup.upload.SnapshotUploadMetrics;
import io.camunda.zeebe.backup.upload.SnapshotUploadPolicy;
import io.camunda.zeebe.backup.upload.SnapshotUploader;
import io.camunda.zeebe.broker.backup.upload.LogUploadService;
import io.camunda.zeebe.broker.backup.upload.RaftJournalReaderAdapter;
import io.camunda.zeebe.broker.system.partitions.PartitionTransitionContext;
import io.camunda.zeebe.broker.system.partitions.PartitionTransitionStep;
import io.camunda.zeebe.journal.JournalReader;
import io.camunda.zeebe.scheduler.SchedulingHints;
import io.camunda.zeebe.scheduler.future.ActorFuture;
import io.camunda.zeebe.scheduler.future.CompletableActorFuture;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.InstantSource;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Installs a one-shot {@link LogUploadService} actor on partition leadership when {@code
 * log-upload-interval} is configured and a {@link BackupStore} is active, together with a
 * background {@link SnapshotUploader} listening for new local snapshots. Without {@code
 * log-upload-interval} (the default), it never touches the object store, so no {@code .seg},
 * history manifest, or snapshot objects are written.
 *
 * <p>Snapshot uploads run on a per-partition virtual-thread-per-task executor. Resource bound per
 * broker: at most one active snapshot upload thread per led partition ({@link SnapshotUploader}'s
 * single-flight drain loop never submits a second drain while one runs), each holding at most one
 * permit of the store's shared {@code ConcurrencyLimitingObjectStore} while it does I/O, so
 * concurrent snapshot requests are {@code min(ledPartitions, storePermits)}. RocksDB {@code .sst}
 * files are uploaded verbatim, so snapshot uploads never use the {@link BackupCompressor}.
 *
 * <p>Ordered after {@link BackupStoreTransitionStep}, {@link UploadProgressTransitionStep}, and
 * {@link BackupServiceTransitionStep} so leader startup has store, progress replication, and backup
 * state ready, and step-down tears down and drains {@link LogUploadService} before closing the
 * scoped backup store.
 */
public final class LogUploadPartitionTransitionStep implements PartitionTransitionStep {

  static final String SCRATCH_DIR_NAME = "backup-upload-scratch";
  static final Tags METRIC_TAGS = Tags.of("component", "log-uploader");
  static final Tags SNAPSHOT_METRIC_TAGS = Tags.of("component", "snapshot-uploader");

  private static final Logger LOG = LoggerFactory.getLogger(LogUploadPartitionTransitionStep.class);

  private final BackupReadRateLimiter readRateLimiter;

  public LogUploadPartitionTransitionStep(final BackupReadRateLimiter readRateLimiter) {
    this.readRateLimiter = Objects.requireNonNull(readRateLimiter, "readRateLimiter");
  }

  @Override
  public void onNewRaftRole(final PartitionTransitionContext context, final Role newRole) {
    final var service = context.getLogUploadService();
    if (service != null) {
      service.cancelInFlight();
    }
    final var snapshotUploader = context.getSnapshotUploader();
    if (snapshotUploader != null) {
      snapshotUploader.closeAsync();
    }
  }

  @Override
  public ActorFuture<Void> prepareTransition(
      final PartitionTransitionContext context, final long term, final Role targetRole) {
    final var service = context.getLogUploadService();
    final var snapshotUploader = context.getSnapshotUploader();
    context.setLogUploadService(null);
    context.setSnapshotUploader(null);

    final CompletableFuture<Void> snapshotClosed;
    if (snapshotUploader != null) {
      final var snapshotStore = context.getPersistedSnapshotStore();
      if (snapshotStore != null) {
        snapshotStore.removeSnapshotListener(snapshotUploader);
      }
      snapshotClosed = snapshotUploader.closeAsync();
    } else {
      snapshotClosed = CompletableFuture.completedFuture(null);
    }

    if (service == null && snapshotUploader == null) {
      return CompletableActorFuture.completed(null);
    }

    final ActorFuture<Void> serviceClosed =
        service != null ? service.closeAsync() : CompletableActorFuture.completed(null);
    final ActorFuture<Void> allClosed = context.getConcurrencyControl().createFuture();
    serviceClosed.onComplete(
        (ignored, serviceErr) ->
            snapshotClosed.whenCompleteAsync(
                (ignoredSnap, snapErr) -> {
                  if (serviceErr != null) {
                    allClosed.completeExceptionally(serviceErr);
                  } else if (snapErr != null) {
                    allClosed.completeExceptionally(snapErr);
                  } else {
                    allClosed.complete(null);
                  }
                },
                context.getConcurrencyControl()));
    return allClosed;
  }

  @Override
  public ActorFuture<Void> transitionTo(
      final PartitionTransitionContext context, final long term, final Role targetRole) {
    final var logUploadInterval =
        context.getBrokerCfg().getData().getBackup().getLogUploadInterval();
    final BackupStore backupStore = context.getBackupStore();
    if (logUploadInterval == null || targetRole != Role.LEADER || backupStore == null) {
      return CompletableActorFuture.completed(null);
    }

    final BackupCompressor compressor = context.getBackupCompressor();
    if (compressor == null) {
      return CompletableActorFuture.completedExceptionally(
          new IllegalStateException(
              "BackupCompressor must be configured when log-upload-interval is set"));
    }

    final var meterRegistry = context.getPartitionTransitionMeterRegistry();
    final LayeredObjectStore objectStore;
    try {
      objectStore =
          LayeredObjectStore.open(
              backupStore, meterRegistry, context.getOpenTelemetry(), METRIC_TAGS);
    } catch (final UnsupportedOperationException e) {
      LOG.warn(
          "Skipping continuous log uploader on partition {}: backup store does not expose an ObjectStore",
          context.getPartitionId(),
          e);
      return CompletableActorFuture.completed(null);
    }
    final var meteredStore = objectStore.metrics();

    final Path scratchDirectory =
        context.getRaftPartition().dataDirectory().toPath().resolve(SCRATCH_DIR_NAME);
    cleanStaleScratchFiles(scratchDirectory);

    final Supplier<Optional<String>> clusterIdSupplier =
        () -> {
          final var configService = context.getClusterConfigurationService();
          if (configService == null) {
            return Optional.empty();
          }
          return configService.getCurrentClusterConfiguration().clusterId();
        };
    final var historySupplier =
        new DeterministicHistorySupplier(clusterIdSupplier, context.partitionId().group());

    final Supplier<JournalReader> readerSupplier =
        () ->
            new RaftJournalReaderAdapter(
                context.getRaftPartition().getServer().openReader(), readRateLimiter);

    final long initialBackupPosition = readInitialBackupPosition(context);
    final LongSupplier initialStartIndexSupplier =
        () -> resolveInitialStartIndex(initialBackupPosition, readerSupplier);

    final var metrics = new LogUploadMetrics(meterRegistry, InstantSource.system());
    final var progressBroadcaster = context.getUploadProgressBroadcaster();
    final var uploader =
        new LogUploader(
            context.getPartitionId(),
            objectStore.store(),
            readerSupplier,
            context.getUploadProgress(),
            ignored -> progressBroadcaster.broadcastCurrent(),
            historySupplier,
            initialStartIndexSupplier,
            compressor,
            scratchDirectory,
            metrics,
            LogUploader.Options.DEFAULT);

    final var service =
        new LogUploadService(
            context.getPartitionId(),
            uploader,
            metrics,
            logUploadInterval,
            () -> context.getRaftPartition().getServer().getCommitIndex(),
            meteredStore);

    final var snapshotStore = context.getPersistedSnapshotStore();
    final SnapshotUploader snapshotUploader =
        snapshotStore != null
            ? createSnapshotUploader(context, backupStore, meterRegistry, historySupplier)
            : null;

    final var submitted =
        context.getActorSchedulingService().submitActor(service, SchedulingHints.ioBound());
    final ActorFuture<Void> installed = context.getConcurrencyControl().createFuture();
    submitted.onComplete(
        (ignored, err) -> {
          if (err != null) {
            closeQuietly(meteredStore);
            if (snapshotUploader != null) {
              snapshotUploader.closeAsync();
            }
            installed.completeExceptionally(err);
          } else if (snapshotUploader != null) {
            context.setLogUploadService(service);
            context.setSnapshotUploader(snapshotUploader);
            // Await asynchronous listener registration before querying getLatestSnapshot() so a
            // snapshot persisted concurrently cannot slip between the two calls, and propagate
            // registration failures cleanly.
            final ActorFuture<Boolean> registered;
            try {
              registered =
                  Objects.requireNonNull(
                      snapshotStore.addSnapshotListener(snapshotUploader),
                      "addSnapshotListener returned null future");
            } catch (final Throwable t) {
              context.setLogUploadService(null);
              context.setSnapshotUploader(null);
              snapshotUploader.closeAsync();
              service.closeAsync();
              installed.completeExceptionally(t);
              return;
            }
            registered.onComplete(
                (added, listenerErr) -> {
                  if (listenerErr != null) {
                    context.setLogUploadService(null);
                    context.setSnapshotUploader(null);
                    snapshotUploader.closeAsync();
                    service.closeAsync();
                    installed.completeExceptionally(listenerErr);
                  } else {
                    snapshotStore.getLatestSnapshot().ifPresent(snapshotUploader::onNewSnapshot);
                    installed.complete(null);
                  }
                },
                context.getConcurrencyControl());
          } else {
            context.setLogUploadService(service);
            installed.complete(null);
          }
        });
    return installed;
  }

  @Override
  public String getName() {
    return "LogUploader";
  }

  /**
   * Builds the partition's background snapshot uploader on its own {@link LayeredObjectStore} (so
   * snapshot I/O is metered and traced inside the store's concurrency limit, tagged separately from
   * log uploads) and its own virtual-thread-per-task executor. Closing the uploader shuts the
   * executor down and removes only the uploader's meters; it never closes the shared backup store.
   */
  private static SnapshotUploader createSnapshotUploader(
      final PartitionTransitionContext context,
      final BackupStore backupStore,
      final MeterRegistry meterRegistry,
      final HistorySupplier historySupplier) {
    final var objectStore =
        LayeredObjectStore.open(
            backupStore, meterRegistry, context.getOpenTelemetry(), SNAPSHOT_METRIC_TAGS);
    final var metrics = new SnapshotUploadMetrics(meterRegistry, InstantSource.system());
    final var executor =
        Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual()
                .name("zeebe-snapshot-upload-p" + context.getPartitionId() + "-", 0)
                .factory());
    return new SnapshotUploader(
        context.getPartitionId(),
        new SnapshotArchive(objectStore.store(), InstantSource.system()),
        historySupplier,
        BackupFormatGate.alwaysNewLayout(),
        SnapshotUploadPolicy.uploadEverySnapshot(),
        executor,
        InstantSource.system(),
        metrics,
        () -> {
          // shutdown(), not close(): this callback may run on the executor's last worker thread
          executor.shutdown();
          metrics.close();
          closeQuietly(objectStore.metrics());
        });
  }

  private static long readInitialBackupPosition(final PartitionTransitionContext context) {
    final var zeebeDb = context.getZeebeDb();
    if (zeebeDb == null) {
      return -1L;
    }
    try {
      final var checkpointState = new DbCheckpointState(zeebeDb, zeebeDb.createContext());
      return checkpointState.getLatestBackupPosition();
    } catch (final RuntimeException e) {
      LOG.warn(
          "Failed to read latest backup position on partition {}; starting log upload from journal head",
          context.getPartitionId(),
          e);
      return -1L;
    }
  }

  static long resolveInitialStartIndex(
      final long initialBackupPosition, final Supplier<JournalReader> readerSupplier) {
    if (initialBackupPosition <= 0L) {
      return 0L;
    }
    try (final JournalReader reader = readerSupplier.get()) {
      final long journalFirstIndex = reader.seekToFirst();
      reader.seekToAsqn(initialBackupPosition);
      // Verify that a retained application entry actually covers initialBackupPosition.
      // seekToAsqn() falls back to journalFirstIndex when no retained entry has ASQN <= target;
      // treating that fallback as contiguous would silently drop records after the backup.
      while (reader.hasNext()) {
        final var record = reader.next();
        final long asqn = record.asqn();
        if (asqn < 0L) {
          continue;
        }
        if (asqn <= initialBackupPosition) {
          return record.index();
        }
        // First retained application entry already starts past initialBackupPosition -> compacted.
        return journalFirstIndex > 1L ? journalFirstIndex - 1L : 0L;
      }
      // Empty journal or only non-application entries remain; if already compacted past index 1,
      // signal a pre-head start index so LogUploader flags a gap unless upload progress or store
      // segments already cover past journalFirstIndex.
      return journalFirstIndex > 1L ? journalFirstIndex - 1L : 0L;
    }
  }

  private static void cleanStaleScratchFiles(final Path scratchDirectory) {
    if (!Files.isDirectory(scratchDirectory)) {
      return;
    }
    try (final var entries = Files.list(scratchDirectory)) {
      entries
          .filter(Files::isRegularFile)
          .filter(
              p -> {
                final String name = p.getFileName().toString();
                return name.startsWith(LogUploader.STAGING_FILE_PREFIX)
                    && name.endsWith(LogUploader.STAGING_FILE_SUFFIX);
              })
          .forEach(
              p -> {
                try {
                  Files.deleteIfExists(p);
                } catch (final IOException e) {
                  LOG.debug("Failed to delete stale backup scratch file {}", p, e);
                }
              });
    } catch (final IOException e) {
      LOG.debug("Failed to scan stale backup scratch directory {}", scratchDirectory, e);
    }
  }

  private static void closeQuietly(final MeteredObjectStore store) {
    try {
      store.close();
    } catch (final RuntimeException e) {
      LOG.debug("Failed to close MeteredObjectStore", e);
    }
  }
}
