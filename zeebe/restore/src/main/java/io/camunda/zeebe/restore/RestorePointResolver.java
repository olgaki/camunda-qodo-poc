/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.restore;

import static java.util.Objects.requireNonNull;

import io.camunda.zeebe.backup.common.BackupMetadata;
import io.camunda.zeebe.backup.common.BackupMetadata.CheckpointEntry;
import io.camunda.zeebe.dynamic.config.state.PartitionRestore;
import io.camunda.zeebe.restore.RestoreFailure.InvalidState;
import io.camunda.zeebe.restore.RestoreFailure.Reason;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.TreeSet;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RestorePointResolver {

  private static final Logger LOG = LoggerFactory.getLogger(RestorePointResolver.class);

  /**
   * Figures out which backups are required for a globally consistent restore that fits the given
   * criteria.
   *
   * @param metadataByPartition the backup metadata for each partition, keyed by partition id
   * @param from the starting timestamp to consider for finding checkpoints, or {@code null} if no
   *     specific starting timestamp is required
   * @param to when provided, the {@link RestorableBackups#globalCheckpointId()} will be as close as
   *     possible. If not provided, {@link RestorableBackups#globalCheckpointId()} will be the
   *     latest common checkpoint.
   * @param exportedPositions the exported position to consider for finding checkpoints, or {@code
   *     null} if no specific position is required
   * @return a {@link RestorableBackups} object containing the required backups for restoration
   */
  public static @NonNull RestorableBackups resolve(
      @NonNull final List<BackupMetadata> metadataByPartition,
      @Nullable final Instant from,
      @Nullable final Instant to,
      @Nullable final Map<Integer, Long> exportedPositions) {
    return resolve(metadataByPartition, from, to, exportedPositions, null);
  }

  /**
   * Like {@link #resolve(List, Instant, Instant, Map)}, but a partition can also be restored to a
   * marker checkpoint after the last backup of a range, up to the position its uploaded log tail
   * covers. Only the range that ends at the tail's backup is extended, up to the first backup or
   * uncovered marker after it.
   *
   * @param uploadedLogTails the uploaded log tail past the last backup of each partition, by
   *     partition id, or {@code null} if no log is uploaded continuously
   */
  public static @NonNull RestorableBackups resolve(
      @NonNull final List<BackupMetadata> metadataByPartition,
      @Nullable final Instant from,
      @Nullable final Instant to,
      @Nullable final Map<Integer, Long> exportedPositions,
      @Nullable final Map<Integer, UploadedLogTail> uploadedLogTails) {
    LOG.atDebug().log(
        "Resolving restore point with from={}, to={}, exportedPositions={}, uploadedLogTails={}",
        from,
        to,
        exportedPositions,
        uploadedLogTails);
    final var restorableCheckpoints =
        findRestorableCheckpointsForPartition(
            metadataByPartition, from, exportedPositions, uploadedLogTails);
    final var commonCheckpoint = findCommonCheckpoint(restorableCheckpoints, exportedPositions, to);
    final var restorableBackups =
        findRequiredBackups(restorableCheckpoints, commonCheckpoint, from, exportedPositions);
    LOG.atDebug().log(
        "Resolved restore point with globalCheckpointId={}",
        restorableBackups.globalCheckpointId());
    return restorableBackups;
  }

  /** Finds all backup-type checkpoints that are required to cover the common checkpoint. */
  private static @NonNull RestorableBackups findRequiredBackups(
      @NonNull final List<RestorableCheckpoints> allRestorableCheckpoints,
      final CommonCheckpoint common,
      final @Nullable Instant from,
      final @Nullable Map<Integer, Long> exportedPositions) {
    final var commonCheckpoint = common.checkpointId();
    LOG.atDebug().log(
        "Finding restorable backups with commonCheckpoint={}, partitionCount={}",
        commonCheckpoint,
        allRestorableCheckpoints.size());
    final var partitions = new HashMap<Integer, PartitionRestore>();
    for (final var restorableCheckpoints : allRestorableCheckpoints) {
      final var partitionId = restorableCheckpoints.partitionId();
      final var backups = new ArrayList<CheckpointEntry>();
      for (final var checkpoint : restorableCheckpoints.checkpoints()) {
        if (checkpoint.checkpointType().shouldCreateBackup()) {
          verifyBackupContiguity(checkpoint, backups);
          backups.add(checkpoint);
          if (checkpoint.checkpointId() >= commonCheckpoint) {
            // Found the last required backup that contains the common checkpoint
            LOG.atTrace()
                .addKeyValue("partition", partitionId)
                .log("Reached commonCheckpoint at checkpointId={}", checkpoint.checkpointId());
            break;
          }
        }
      }
      // non-null: findCommonCheckpoint only returns a checkpoint every partition has
      final var restorePoint = requireNonNull(common.entriesByPartition().get(partitionId));
      final var uploadedLogTail = restorableCheckpoints.uploadedLogTail();
      if (backups.getLast().checkpointId() < commonCheckpoint
          && !isCoveredTrailingMarker(backups.getLast(), restorePoint, uploadedLogTail)) {
        throw new InvalidState(
            Reason.BACKUPS_INCONSISTENT,
            String.format(
                "Last restorable backup %d for partition %d does not cover the common checkpoint %d",
                backups.getLast().checkpointId(), partitionId, commonCheckpoint));
      }
      discardUnnecessaryBackups(
          backups,
          commonCheckpoint,
          from,
          exportedPositions != null ? exportedPositions.get(partitionId) : null);
      LOG.atDebug()
          .addKeyValue("partition", partitionId)
          .log("Found required backups: requiredBackups={}", backups.size());
      verifyLogCanEndAtRestorePoint(partitionId, backups, restorePoint, uploadedLogTail);
      partitions.put(
          partitionId,
          new PartitionRestore(
              backups.stream()
                  .map(CheckpointEntry::checkpointId)
                  .collect(Collectors.toCollection(TreeSet::new)),
              OptionalLong.of(restorePoint.checkpointPosition())));
    }
    return new RestorableBackups(commonCheckpoint, partitions);
  }

  /**
   * Discards backups that are not necessary for restoring. A backup is not necessary if it is from
   * before the {@code from} timestamp or before the exported position. Retains at least one backup
   * at or before the common checkpoint, even if it is unnecessary according to these rules. If both
   * {@code from} and {@code exportedPosition} are provided, we only trim based on {@code from}
   * because the user specifically requested it.
   */
  private static void discardUnnecessaryBackups(
      final ArrayList<CheckpointEntry> backups,
      final long commonCheckpoint,
      final @Nullable Instant from,
      final @Nullable Long exportedPosition) {
    // For 'from': remove all backups whose timestamp is before 'from'.
    if (from != null) {
      discardUnnecessaryBackupsBeforeTimestamp(backups, commonCheckpoint, from, exportedPosition);
    }

    // For 'exportedPosition': keep the last backup whose position is below exportedPosition and
    // remove everything before it.
    else if (exportedPosition != null) {
      discardUnnecessaryBackupsBelowExporterPosition(backups, exportedPosition);
    }
  }

  /**
   * Retains the last backup whose position is below the exported position. Discards all previous
   * backups because they are not needed for resuming exporting after restore.
   */
  private static void discardUnnecessaryBackupsBelowExporterPosition(
      final ArrayList<CheckpointEntry> backups, final @NonNull Long exportedPosition) {
    final var lastBeforeExported =
        lastBackupAtOrBefore(backups, CheckpointEntry::checkpointPosition, exportedPosition);
    if (lastBeforeExported > 0) {
      backups.subList(0, lastBeforeExported).clear();
    }
  }

  /**
   * Removes all backups before the given timestamp, except the last one at or before the common
   * checkpoint. The restore starts from the first remaining backup's snapshot, which must not be
   * ahead of the common checkpoint, and so cannot be the one of a backup after a marker. Throws if
   * the exported position is not covered by the remaining backups.
   */
  private static void discardUnnecessaryBackupsBeforeTimestamp(
      final ArrayList<CheckpointEntry> backups,
      final long commonCheckpoint,
      final @NonNull Instant from,
      final @Nullable Long exportedPosition) {
    final var lastAtCommonCheckpoint =
        lastBackupAtOrBefore(backups, CheckpointEntry::checkpointId, commonCheckpoint);
    var firstRetained = 0;
    while (firstRetained < lastAtCommonCheckpoint
        && backups.get(firstRetained).checkpointTimestamp().isBefore(from)) {
      firstRetained++;
    }
    backups.subList(0, firstRetained).clear();
    if (exportedPosition != null && backups.getFirst().checkpointPosition() > exportedPosition) {
      throw new InvalidState(
          Reason.RESTORE_POINT_UNAVAILABLE,
          String.format(
              "After discarding backups before %s, the exporter position %d is not covered by the first remaining backup %s",
              from, exportedPosition, backups.getFirst()));
    }
  }

  /**
   * The index of the last of the given backups, in ascending order, whose {@code key} is at most
   * {@code bound}, or -1 if none is.
   */
  private static int lastBackupAtOrBefore(
      final List<CheckpointEntry> backups,
      final ToLongFunction<CheckpointEntry> key,
      final long bound) {
    var last = -1;
    while (last + 1 < backups.size() && key.applyAsLong(backups.get(last + 1)) <= bound) {
      last++;
    }
    return last;
  }

  /**
   * Whether the restore point is a marker after the last backup that the uploaded log tail past
   * that backup covers, so the restored log continues past the backup's checkpoint up to it.
   */
  private static boolean isCoveredTrailingMarker(
      final CheckpointEntry lastBackup,
      final CheckpointEntry restorePoint,
      final @Nullable UploadedLogTail uploadedLogTail) {
    return uploadedLogTail != null
        && uploadedLogTail.rangeEndBackupId() == lastBackup.checkpointId()
        && !restorePoint.checkpointType().shouldCreateBackup()
        && restorePoint.checkpointId() > lastBackup.checkpointId()
        && restorePoint.checkpointPosition() > lastBackup.checkpointPosition()
        && restorePoint.checkpointPosition() <= uploadedLogTail.latestUploadedPosition();
  }

  /**
   * Sanity check that the partition's restored log can end at the restore point. The log starts at
   * the first backup's snapshot and continues past the second to last backup, so the restore point
   * must be after that backup, or be the only backup itself, whose snapshot can be ahead of any
   * earlier position. It ends at the last backup, or at a marker after it that the uploaded log
   * tail covers.
   */
  private static void verifyLogCanEndAtRestorePoint(
      final int partitionId,
      final List<CheckpointEntry> backups,
      final CheckpointEntry restorePoint,
      final @Nullable UploadedLogTail uploadedLogTail) {
    final var position = restorePoint.checkpointPosition();
    final var lastBackupPosition = backups.getLast().checkpointPosition();
    final var lowestPosition =
        backups.size() == 1
            ? lastBackupPosition
            : backups.get(backups.size() - 2).checkpointPosition() + 1;
    final var highestPosition =
        isCoveredTrailingMarker(backups.getLast(), restorePoint, uploadedLogTail)
            ? position
            : lastBackupPosition;
    if (position < lowestPosition || position > highestPosition) {
      throw new InvalidState(
          Reason.RESTORE_POINT_UNAVAILABLE,
          String.format(
              "Cannot restore partition %d up to checkpoint %d at position %d: it must be in [%d, %d], where a log restored from backups %s can end",
              partitionId,
              restorePoint.checkpointId(),
              position,
              lowestPosition,
              highestPosition,
              backups.stream().map(CheckpointEntry::checkpointId).toList()));
    }
  }

  /**
   * Sanity check that the backups are actually contiguous. This should already be the case because
   * they are all from the same range, but it doesn't hurt to double-check. Streaming-layout backups
   * record explicit range contiguity independently of their standalone {@code firstLogPosition}
   * snapshot boundary, so explicit contiguity is honored while legacy backups retain strict
   * boundary checking.
   */
  private static void verifyBackupContiguity(
      @NonNull final CheckpointEntry checkpoint,
      @NonNull final List<CheckpointEntry> previousBackups) {
    if (previousBackups.isEmpty() || checkpoint.isExplicitlyContiguous()) {
      return;
    }

    final var firstLogPosition = checkpoint.getFirstLogPositionOrDefault();
    final var previousBackup = previousBackups.getLast();
    final var previousBackupPosition = previousBackup.checkpointPosition();
    if (firstLogPosition > previousBackupPosition + 1) {
      throw new InvalidState(
          Reason.BACKUPS_INCONSISTENT,
          String.format(
              "Unexpected data gaps between backup %s with first log position %d and backup %s with checkpoint position %d",
              checkpoint.checkpointId(),
              checkpoint.checkpointPosition(),
              previousBackup.checkpointId(),
              previousBackupPosition));
    }
  }

  /**
   * Finds a list of checkpoints for each partition that start from the given timestamp or exported
   * position.
   */
  private static @NonNull List<RestorableCheckpoints> findRestorableCheckpointsForPartition(
      @NonNull final List<BackupMetadata> metadataByPartition,
      @Nullable final Instant from,
      @Nullable final Map<Integer, Long> exportedPositions,
      @Nullable final Map<Integer, UploadedLogTail> uploadedLogTails) {
    return metadataByPartition.stream()
        .map(
            entry -> {
              final var exportedPosition =
                  exportedPositions != null ? exportedPositions.get(entry.partitionId()) : null;
              final var uploadedLogTail =
                  uploadedLogTails != null ? uploadedLogTails.get(entry.partitionId()) : null;
              return findRestorableCheckpointsForPartition(
                  from, exportedPosition, uploadedLogTail, entry);
            })
        .toList();
  }

  /**
   * For a given partition, finds a list of checkpoints that start from the given timestamp or
   * exported position.
   */
  private static @NonNull RestorableCheckpoints findRestorableCheckpointsForPartition(
      @Nullable final Instant from,
      @Nullable final Long exportedPosition,
      @Nullable final UploadedLogTail uploadedLogTail,
      @NonNull final BackupMetadata metadata) {
    final var restorableRange =
        findRestorableRange(from, exportedPosition, uploadedLogTail, metadata);
    final var restorableCheckpoints = findRestorableCheckpointsInRange(metadata, restorableRange);
    return new RestorableCheckpoints(
        metadata.partitionId(), restorableCheckpoints, restorableRange.uploadedLogTail());
  }

  /**
   * Finds the common checkpoint closest to the given timestamp for all partitions. If no timestamp
   * is provided, uses the latest common checkpoint.
   */
  private static CommonCheckpoint findCommonCheckpoint(
      @NonNull final List<RestorableCheckpoints> allRestorableCheckpoints,
      @Nullable final Map<Integer, Long> exportedPositions,
      @Nullable final Instant to) {
    LOG.atDebug().log(
        "Finding common checkpoint closest to {} which covers exported positions {}",
        to,
        exportedPositions);
    final Queue<CheckpointEntry> candidates;
    if (to == null) {
      candidates =
          new LinkedBlockingDeque<>(allRestorableCheckpoints.getFirst().checkpoints().reversed());
    } else {
      candidates =
          allRestorableCheckpoints.getFirst().checkpoints().stream()
              .sorted(
                  Comparator.comparing(o -> Duration.between(to, o.checkpointTimestamp()).abs()))
              .collect(Collectors.toCollection(LinkedBlockingDeque::new));
    }
    LOG.atTrace().log("Evaluating {} candidates", candidates.size());
    CheckpointEntry candidate;
    while ((candidate = candidates.poll()) != null) {
      LOG.atTrace().log("Evaluating common checkpoint candidate {}", candidate.checkpointId());
      final var entriesByPartition = new HashMap<Integer, CheckpointEntry>();
      boolean missing = false;
      for (final var restorableCheckpoints : allRestorableCheckpoints) {
        final var exportedPosition =
            exportedPositions != null
                ? exportedPositions.get(restorableCheckpoints.partitionId())
                : null;
        final var entry =
            findEntryForCandidate(
                restorableCheckpoints, candidate.checkpointId(), exportedPosition);
        if (entry == null) {
          missing = true;
          break;
        }
        entriesByPartition.put(restorableCheckpoints.partitionId(), entry);
      }
      if (!missing) {
        LOG.atDebug().log("Found common checkpoint {}", candidate.checkpointId());
        return new CommonCheckpoint(candidate.checkpointId(), entriesByPartition);
      }
    }
    throw new InvalidState(
        Reason.RESTORE_POINT_UNAVAILABLE,
        "Could not find common checkpoint across partitions. Restorable checkpoint count per partition: %s"
            .formatted(
                allRestorableCheckpoints.stream()
                    .collect(
                        Collectors.toMap(
                            RestorableCheckpoints::partitionId, rc -> rc.checkpoints().size()))));
  }

  /**
   * Returns the partition's entry for the candidate checkpoint, or null if the partition cannot be
   * restored to it.
   */
  private static @Nullable CheckpointEntry findEntryForCandidate(
      final RestorableCheckpoints restorableCheckpoints,
      final long candidateId,
      @Nullable final Long exportedPosition) {
    final var entry = findCheckpointInfo(restorableCheckpoints.checkpoints(), candidateId);
    final String reason;
    if (entry == null) {
      reason = "is not found";
    } else if (!restorableCheckpoints.hasBackupUpTo(candidateId)) {
      reason = "has no backup at or before it to restore from";
    } else if (exportedPosition != null && entry.checkpointPosition() < exportedPosition) {
      reason =
          "has checkpoint position %d, below the required exported position %d"
              .formatted(entry.checkpointPosition(), exportedPosition);
    } else {
      return entry;
    }
    LOG.atTrace()
        .addKeyValue("partition", restorableCheckpoints.partitionId())
        .log("Candidate checkpoint {} {}", candidateId, reason);
    return null;
  }

  /**
   * Finds all checkpoints that fit within the given range, including the markers after its last
   * backup that its uploaded log tail covers.
   */
  private static @NonNull List<CheckpointEntry> findRestorableCheckpointsInRange(
      @NonNull final BackupMetadata metadata, @NonNull final RestorableRange restorableRange) {
    return metadata.checkpoints().stream()
        .filter(
            checkpointEntry -> {
              final var checkpointPosition = checkpointEntry.checkpointPosition();
              return (checkpointPosition >= restorableRange.start().getFirstLogPositionOrDefault())
                  && (checkpointPosition <= restorableRange.end().checkpointPosition());
            })
        .collect(Collectors.toCollection(ArrayList::new));
  }

  /**
   * Finds a range that fits the given {@code from} and {@code exportedPosition} criteria. A range
   * ends at its last backup, or at the last marker after it that the uploaded log tail past that
   * backup covers.
   */
  private static @NonNull RestorableRange findRestorableRange(
      @Nullable final Instant from,
      @Nullable final Long exportedPosition,
      @Nullable final UploadedLogTail uploadedLogTail,
      @NonNull final BackupMetadata metadata) {
    // An exported position of -1 means nothing has been exported yet, so the backup needs to
    // start from position 1 (the first exportable log entry).
    final Long effectiveExportedPosition =
        exportedPosition != null && exportedPosition < 0 ? Long.valueOf(1L) : exportedPosition;
    LOG.atDebug()
        .addKeyValue("partition", metadata.partitionId())
        .log(
            "Finding restorable range covering {} and exported position {} in {} available ranges",
            from,
            effectiveExportedPosition,
            metadata.ranges().size());
    return metadata.ranges().stream()
        .<RestorableRange>mapMulti(
            (range, consumer) -> {
              final var startInfo = findCheckpointInfo(metadata.checkpoints(), range.start());
              final var endInfo = findCheckpointInfo(metadata.checkpoints(), range.end());
              if (startInfo == null || endInfo == null) {
                throw new InvalidState(
                    Reason.BACKUPS_INCONSISTENT,
                    "Could not find checkpoint info for range %s in partition %d. Number of available checkpoints: %d"
                        .formatted(range, metadata.partitionId(), metadata.checkpoints().size()));
              }
              final var rangeTail =
                  uploadedLogTail != null && uploadedLogTail.rangeEndBackupId() == range.end()
                      ? uploadedLogTail
                      : null;
              final var effectiveEnd = effectiveRangeEnd(metadata, endInfo, rangeTail);
              if (from != null && startInfo.checkpointTimestamp().isAfter(from)) {
                LOG.atInfo()
                    .addKeyValue("partition", metadata.partitionId())
                    .log(
                        "Skipping range [{}, {}] because it starts at {}, after requested time {}",
                        range.start(),
                        range.end(),
                        startInfo.checkpointTimestamp(),
                        from);
                return;
              }
              if (from != null && effectiveEnd.checkpointTimestamp().isBefore(from)) {
                LOG.atInfo()
                    .addKeyValue("partition", metadata.partitionId())
                    .log(
                        "Skipping range [{}, {}] because it ends at {}, before requested time {}",
                        range.start(),
                        range.end(),
                        effectiveEnd.checkpointTimestamp(),
                        from);
                return;
              }
              if (effectiveExportedPosition != null
                  && startInfo.getFirstLogPositionOrDefault() > effectiveExportedPosition) {
                LOG.atInfo()
                    .addKeyValue("partition", metadata.partitionId())
                    .log(
                        "Skipping range [{}, {}] because the first log position {} is after required exported position {}",
                        range.start(),
                        range.end(),
                        startInfo.firstLogPosition(),
                        effectiveExportedPosition);
                return;
              }
              if (effectiveExportedPosition != null
                  && effectiveEnd.checkpointPosition() < effectiveExportedPosition) {
                LOG.atInfo()
                    .addKeyValue("partition", metadata.partitionId())
                    .log(
                        "Skipping range [{}, {}] because the last log position {} is before the required exported position {}",
                        range.start(),
                        range.end(),
                        effectiveEnd.checkpointPosition(),
                        effectiveExportedPosition);
                return;
              }
              LOG.atDebug()
                  .addKeyValue("partition", metadata.partitionId())
                  .log(
                      "Found restorable range [{}, {}] ending at checkpoint {}",
                      range.start(),
                      range.end(),
                      effectiveEnd.checkpointId());
              consumer.accept(new RestorableRange(startInfo, effectiveEnd, rangeTail));
            })
        .findAny()
        .orElseThrow(
            () ->
                new InvalidState(
                    Reason.RESTORE_POINT_UNAVAILABLE,
                    "No usable range found for partition %d with from=%s, exportedPosition=%s. Available ranges: %s"
                        .formatted(
                            metadata.partitionId(),
                            from,
                            effectiveExportedPosition,
                            metadata.ranges())));
  }

  /**
   * The last checkpoint the range ending at {@code rangeEnd} can be restored to: {@code rangeEnd}
   * itself, or the last of the markers following it whose position the uploaded log tail past it
   * covers, up to the next backup.
   */
  private static @NonNull CheckpointEntry effectiveRangeEnd(
      @NonNull final BackupMetadata metadata,
      @NonNull final CheckpointEntry rangeEnd,
      @Nullable final UploadedLogTail uploadedLogTail) {
    if (uploadedLogTail == null) {
      return rangeEnd;
    }
    var effectiveEnd = rangeEnd;
    for (final var checkpoint : metadata.checkpoints()) {
      if (checkpoint.checkpointId() <= rangeEnd.checkpointId()) {
        continue;
      }
      if (checkpoint.checkpointType().shouldCreateBackup()
          || checkpoint.checkpointPosition() > uploadedLogTail.latestUploadedPosition()) {
        break;
      }
      effectiveEnd = checkpoint;
    }
    return effectiveEnd;
  }

  /** Binary search for a checkpoint entry in a sorted list of checkpoint entries. */
  private static @Nullable CheckpointEntry findCheckpointInfo(
      @NonNull final List<CheckpointEntry> list, final long checkpointId) {
    int low = 0;
    int high = list.size() - 1;

    while (low <= high) {
      final int mid = (low + high) >>> 1;
      final var midVal = list.get(mid);
      final int cmp = Long.compare(midVal.checkpointId(), checkpointId);

      if (cmp < 0) {
        low = mid + 1;
      } else if (cmp > 0) {
        high = mid - 1;
      } else {
        return midVal; // checkpoint found
      }
    }
    return null; // key not found
  }

  /**
   * The last confirmed backup of a partition's latest range and the highest record position of the
   * log uploaded after it, which a restore can continue the backup's log up to.
   *
   * @param rangeEndBackupId the id of the backup that ends the range whose uploaded log was read
   * @param latestUploadedPosition the highest record position uploaded after that backup
   */
  public record UploadedLogTail(long rangeEndBackupId, long latestUploadedPosition) {}

  /**
   * @param start the first backup of the range
   * @param end the last checkpoint of the range: its last backup, or a marker after it that the
   *     uploaded log tail covers
   * @param uploadedLogTail the uploaded log tail past the range's last backup, if it extends the
   *     range
   */
  public record RestorableRange(
      @NonNull CheckpointEntry start,
      @NonNull CheckpointEntry end,
      @Nullable UploadedLogTail uploadedLogTail) {}

  /**
   * @param checkpoints the partition's checkpoints that can be restored, in ascending order
   * @param uploadedLogTail the uploaded log tail past the last backup of the checkpoints' range, if
   *     it extends the range
   */
  public record RestorableCheckpoints(
      int partitionId,
      @NonNull List<CheckpointEntry> checkpoints,
      @Nullable UploadedLogTail uploadedLogTail) {

    /**
     * Whether a backup at or before the given checkpoint can be restored from. A restore starts
     * from a backup's snapshot, which can be ahead of a marker taken before that backup.
     */
    boolean hasBackupUpTo(final long checkpointId) {
      final var backups =
          checkpoints.stream()
              .filter(checkpoint -> checkpoint.checkpointType().shouldCreateBackup())
              .toList();
      return lastBackupAtOrBefore(backups, CheckpointEntry::checkpointId, checkpointId) >= 0;
    }
  }

  /**
   * @param checkpointId the checkpoint every partition is restored to, a backup or a marker
   * @param entriesByPartition the checkpoint as each partition recorded it, by partition id
   */
  private record CommonCheckpoint(
      long checkpointId, Map<Integer, CheckpointEntry> entriesByPartition) {}

  /**
   * @param globalCheckpointId the checkpoint every partition is restored to, a backup or a marker
   * @param partitions what each partition is restored from, by partition id. Its restored log ends
   *     at the global checkpoint as the partition recorded it.
   */
  public record RestorableBackups(
      long globalCheckpointId, Map<Integer, PartitionRestore> partitions) {}
}
