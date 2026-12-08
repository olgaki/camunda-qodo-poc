/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.it.rdbms.db.cases;

import static io.camunda.it.rdbms.db.fixtures.CaseFixtures.createAndSaveCase;
import static io.camunda.it.rdbms.db.fixtures.CaseFixtures.createRandomized;
import static io.camunda.it.rdbms.db.fixtures.CaseFixtures.createStage;
import static io.camunda.it.rdbms.db.fixtures.CommonFixtures.generateRandomString;
import static io.camunda.it.rdbms.db.fixtures.CommonFixtures.nextKey;
import static io.camunda.it.rdbms.db.fixtures.CommonFixtures.nextStringId;
import static io.camunda.it.rdbms.db.fixtures.CommonFixtures.resourceAccessChecksFromResourceIds;
import static io.camunda.it.rdbms.db.fixtures.CommonFixtures.resourceAccessChecksFromTenantIds;
import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.db.rdbms.read.service.CaseDbReader;
import io.camunda.db.rdbms.write.domain.CaseDbModel;
import io.camunda.it.rdbms.db.util.CamundaRdbmsInvocationContextProviderExtension;
import io.camunda.it.rdbms.db.util.CamundaRdbmsTestApplication;
import io.camunda.search.entities.CaseEntity;
import io.camunda.search.entities.CaseEntity.CaseStageEntity;
import io.camunda.search.entities.CaseEntity.CaseStageState;
import io.camunda.search.entities.CaseEntity.CaseState;
import io.camunda.search.filter.CaseFilter;
import io.camunda.search.query.CaseQuery;
import io.camunda.search.query.SearchQueryResult;
import io.camunda.security.api.model.authz.AuthorizationResourceType;
import io.camunda.security.core.authz.ResourceAccessChecks;
import io.camunda.util.ObjectBuilder;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

@Tag("rdbms")
@ExtendWith(CamundaRdbmsInvocationContextProviderExtension.class)
public class CaseIT {

  public static final int PARTITION_ID = 0;

  @TestTemplate
  public void shouldSaveAndGetByKeyWithStagesSortedByElementId(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();

    final var caseModel =
        createAndSaveCase(
            rdbmsWriters,
            b -> b.state(CaseState.ACTIVE),
            createStage(0, "C", CaseStageState.NOT_STARTED),
            createStage(0, "A", CaseStageState.ACTIVE, "B", "C"),
            createStage(0, "B", CaseStageState.COMPLETED));

    final var entity = reader.getByKey(caseModel.caseKey(), ResourceAccessChecks.disabled());

    assertThat(entity).isNotNull();
    assertThat(entity.caseKey()).isEqualTo(caseModel.caseKey());
    assertThat(entity.processInstanceKey()).isEqualTo(caseModel.processInstanceKey());
    assertThat(entity.processDefinitionId()).isEqualTo(caseModel.processDefinitionId());
    assertThat(entity.tenantId()).isEqualTo(caseModel.tenantId());
    assertThat(entity.businessId()).isEqualTo(caseModel.businessId());
    assertThat(entity.title()).isEqualTo(caseModel.title());
    assertThat(entity.state()).isEqualTo(CaseState.ACTIVE);
    assertThat(entity.stages())
        .extracting(CaseStageEntity::elementId)
        .containsExactly("A", "B", "C");
    assertThat(entity.stages().get(0).nextStageIds()).containsExactlyInAnyOrder("B", "C");
    assertThat(entity.stages().get(0).state()).isEqualTo(CaseStageState.ACTIVE);
    assertThat(entity.stages().get(1).nextStageIds()).isEmpty();
    assertThat(entity.stages().get(2).nextStageIds()).isEmpty();
    assertThat(entity.stages().get(2).state()).isEqualTo(CaseStageState.NOT_STARTED);
  }

  @TestTemplate
  public void shouldUpdateStateAndBusinessId(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b.state(CaseState.ACTIVE));

    rdbmsWriters.getCaseWriter().updateState(caseModel.caseKey(), CaseState.SUSPENDED);
    rdbmsWriters.flush();
    assertThat(getByKey(reader, caseModel.caseKey()).state()).isEqualTo(CaseState.SUSPENDED);

    rdbmsWriters.getCaseWriter().updateState(caseModel.caseKey(), CaseState.ACTIVE);
    rdbmsWriters.getCaseWriter().updateBusinessId(caseModel.caseKey(), "new-business-id");
    rdbmsWriters.flush();

    final var entity = getByKey(reader, caseModel.caseKey());
    assertThat(entity.state()).isEqualTo(CaseState.ACTIVE);
    assertThat(entity.businessId()).isEqualTo("new-business-id");
    assertThat(entity.title()).isEqualTo(caseModel.title());
    assertThat(entity.tenantId()).isEqualTo(caseModel.tenantId());
    assertThat(entity.processDefinitionId()).isEqualTo(caseModel.processDefinitionId());
    assertThat(entity.processInstanceKey()).isEqualTo(caseModel.processInstanceKey());
  }

  @TestTemplate
  public void shouldUpdateStageState(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel =
        createAndSaveCase(
            rdbmsWriters,
            b -> b,
            createStage(0, "A", CaseStageState.NOT_STARTED, "B"),
            createStage(0, "B", CaseStageState.NOT_STARTED));

    rdbmsWriters.getCaseWriter().updateStageState(caseModel.caseKey(), "A", CaseStageState.ACTIVE);
    rdbmsWriters.flush();

    final var stages = getByKey(reader, caseModel.caseKey()).stages();
    assertThat(stages.get(0).state()).isEqualTo(CaseStageState.ACTIVE);
    assertThat(stages.get(0).nextStageIds()).containsExactly("B");
    assertThat(stages.get(1).state()).isEqualTo(CaseStageState.NOT_STARTED);
  }

  @TestTemplate
  public void shouldApplyAllWritesInOrderWithinOneFlush(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var writer = rdbmsWriters.getCaseWriter();
    final var caseModel = createRandomized(b -> b.state(CaseState.ACTIVE));

    writer.create(caseModel);
    writer.createStage(createStage(caseModel.caseKey(), "A", CaseStageState.NOT_STARTED, "B"));
    writer.updateStageState(caseModel.caseKey(), "A", CaseStageState.ACTIVE);
    writer.updateBusinessId(caseModel.caseKey(), "same-flush-business-id");
    writer.updateState(caseModel.caseKey(), CaseState.SUSPENDED);
    writer.updateState(caseModel.caseKey(), CaseState.ACTIVE);
    writer.updateState(caseModel.caseKey(), CaseState.COMPLETED);
    rdbmsWriters.flush();

    final var entity = getByKey(reader, caseModel.caseKey());
    assertThat(entity.state()).isEqualTo(CaseState.COMPLETED);
    assertThat(entity.businessId()).isEqualTo("same-flush-business-id");
    assertThat(entity.stages()).hasSize(1);
    assertThat(entity.stages().getFirst().state()).isEqualTo(CaseStageState.ACTIVE);
    assertThat(entity.stages().getFirst().nextStageIds()).containsExactly("B");
  }

  @TestTemplate
  public void shouldFindByCaseKey(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b);
    createAndSaveCase(rdbmsWriters, b -> b);

    final var result = search(reader, f -> f.caseKeys(caseModel.caseKey()));

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
  }

  @TestTemplate
  public void shouldFindByProcessInstanceKey(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b);
    createAndSaveCase(rdbmsWriters, b -> b);

    final var result = search(reader, f -> f.processInstanceKeys(caseModel.processInstanceKey()));

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
  }

  @TestTemplate
  public void shouldFindByProcessDefinitionId(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b);
    createAndSaveCase(rdbmsWriters, b -> b);

    final var result = search(reader, f -> f.processDefinitionIds(caseModel.processDefinitionId()));

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
  }

  @TestTemplate
  public void shouldFindByBusinessId(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var businessId = "business-" + nextStringId();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b.businessId(businessId));
    createAndSaveCase(rdbmsWriters, b -> b);

    final var result = search(reader, f -> f.businessIds(businessId));

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
  }

  @TestTemplate
  public void shouldFindByTitle(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var title = "title-" + nextStringId();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b.title(title));
    createAndSaveCase(rdbmsWriters, b -> b);

    final var result = search(reader, f -> f.titles(title));

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
  }

  @TestTemplate
  public void shouldFindByState(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var tenantId = "tenant-" + nextStringId();
    final var suspended =
        createAndSaveCase(rdbmsWriters, b -> b.tenantId(tenantId).state(CaseState.SUSPENDED));
    createAndSaveCase(rdbmsWriters, b -> b.tenantId(tenantId).state(CaseState.ACTIVE));

    final var result = search(reader, f -> f.tenantIds(tenantId).states("SUSPENDED"));

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.items().getFirst().caseKey()).isEqualTo(suspended.caseKey());
  }

  @TestTemplate
  public void shouldFindByTenantId(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b);
    createAndSaveCase(rdbmsWriters, b -> b);

    final var result = search(reader, f -> f.tenantIds(caseModel.tenantId()));

    assertThat(result.total()).isEqualTo(1);
    assertThat(result.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
  }

  @TestTemplate
  public void shouldFindByStageElementIdOnly(final CamundaRdbmsTestApplication testApplication) {
    final var fixture = saveStageFilterFixture(testApplication);

    final var result =
        search(
            fixture.reader(),
            f -> f.tenantIds(fixture.tenantId()).stages(s -> s.elementIds("review")));

    assertThat(result.items())
        .extracting(CaseEntity::caseKey)
        .containsExactly(fixture.withReview());
  }

  @TestTemplate
  public void shouldFindByStageStateOnly(final CamundaRdbmsTestApplication testApplication) {
    final var fixture = saveStageFilterFixture(testApplication);

    final var result =
        search(
            fixture.reader(),
            f -> f.tenantIds(fixture.tenantId()).stages(s -> s.states("COMPLETED")));

    assertThat(result.items())
        .extracting(CaseEntity::caseKey)
        .containsExactly(fixture.withReview());
  }

  @TestTemplate
  public void shouldMatchStageFilterWithElementIdAndStateFromSameStage(
      final CamundaRdbmsTestApplication testApplication) {
    final var fixture = saveStageFilterFixture(testApplication);

    final var result =
        search(
            fixture.reader(),
            f ->
                f.tenantIds(fixture.tenantId())
                    .stages(s -> s.elementIds("review").states("ACTIVE")));

    assertThat(result.items())
        .extracting(CaseEntity::caseKey)
        .containsExactly(fixture.withReview());
  }

  @TestTemplate
  public void shouldNotMatchStageFilterWithElementIdAndStateFromDifferentStages(
      final CamundaRdbmsTestApplication testApplication) {
    final var fixture = saveStageFilterFixture(testApplication);

    // "review" is ACTIVE and "approve" is COMPLETED; no single stage is review + COMPLETED
    final var result =
        search(
            fixture.reader(),
            f ->
                f.tenantIds(fixture.tenantId())
                    .stages(s -> s.elementIds("review").states("COMPLETED")));

    assertThat(result.total()).isZero();
    assertThat(result.items()).isEmpty();
  }

  @TestTemplate
  public void shouldCombineTwoStageFiltersWithAnd(
      final CamundaRdbmsTestApplication testApplication) {
    final var fixture = saveStageFilterFixture(testApplication);

    final var both =
        search(
            fixture.reader(),
            f ->
                f.tenantIds(fixture.tenantId())
                    .stages(s -> s.elementIds("review").states("ACTIVE"))
                    .stages(s -> s.elementIds("approve").states("COMPLETED")));
    final var oneMissing =
        search(
            fixture.reader(),
            f ->
                f.tenantIds(fixture.tenantId())
                    .stages(s -> s.elementIds("review"))
                    .stages(s -> s.elementIds("unknown")));

    assertThat(both.items()).extracting(CaseEntity::caseKey).containsExactly(fixture.withReview());
    assertThat(oneMissing.total()).isZero();
  }

  @TestTemplate
  public void shouldNeverMatchStageFilterForCaseWithoutStages(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var tenantId = "tenant-" + nextStringId();
    createAndSaveCase(rdbmsWriters, b -> b.tenantId(tenantId));

    final var result =
        search(reader, f -> f.tenantIds(tenantId).stages(s -> s.states("ACTIVE", "NOT_STARTED")));

    assertThat(result.total()).isZero();
  }

  @TestTemplate
  public void shouldAttachStagesToEveryCaseOfPage(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var tenantId = "tenant-" + nextStringId();
    final var case1 =
        createAndSaveCase(
            rdbmsWriters,
            b -> b.tenantId(tenantId),
            createStage(0, "A", CaseStageState.ACTIVE, "B"),
            createStage(0, "B", CaseStageState.NOT_STARTED));
    final var case2 =
        createAndSaveCase(
            rdbmsWriters, b -> b.tenantId(tenantId), createStage(0, "X", CaseStageState.COMPLETED));
    final var case3 =
        createAndSaveCase(
            rdbmsWriters,
            b -> b.tenantId(tenantId),
            createStage(0, "Y", CaseStageState.TERMINATED),
            createStage(0, "Z", CaseStageState.ACTIVE));

    final var all = search(reader, f -> f.tenantIds(tenantId));
    assertThat(all.total()).isEqualTo(3);
    assertThat(all.items()).hasSize(3);
    for (final var entity : all.items()) {
      final var expected =
          entity.caseKey().equals(case1.caseKey())
              ? List.of("A", "B")
              : entity.caseKey().equals(case2.caseKey()) ? List.of("X") : List.of("Y", "Z");
      assertThat(entity.stages()).extracting(CaseStageEntity::elementId).isEqualTo(expected);
    }
    assertThat(case3.caseKey()).isNotNull();

    final var page =
        reader.search(
            CaseQuery.of(
                q ->
                    q.filter(f -> f.tenantIds(tenantId))
                        .sort(s -> s.caseKey().asc())
                        .page(p -> p.from(0).size(2))),
            ResourceAccessChecks.disabled());
    assertThat(page.total()).isEqualTo(3);
    assertThat(page.items()).hasSize(2);
    assertThat(page.items().get(0).caseKey()).isEqualTo(case1.caseKey());
    assertThat(page.items().get(0).stages())
        .extracting(CaseStageEntity::elementId)
        .containsExactly("A", "B");
    assertThat(page.items().get(1).caseKey()).isEqualTo(case2.caseKey());
    assertThat(page.items().get(1).stages())
        .extracting(CaseStageEntity::elementId)
        .containsExactly("X");
  }

  @TestTemplate
  public void shouldRespectProcessDefinitionAuthorization(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b);
    createAndSaveCase(rdbmsWriters, b -> b);
    final var query = CaseQuery.of(q -> q);

    final var authorized =
        reader.search(
            query,
            resourceAccessChecksFromResourceIds(
                AuthorizationResourceType.PROCESS_DEFINITION, caseModel.processDefinitionId()));
    final var otherDefinition =
        reader.search(
            query,
            resourceAccessChecksFromResourceIds(
                AuthorizationResourceType.PROCESS_DEFINITION, "other-" + nextStringId()));
    final var noAccess =
        reader.search(
            query,
            resourceAccessChecksFromResourceIds(
                AuthorizationResourceType.PROCESS_DEFINITION, List.of()));

    assertThat(authorized.total()).isEqualTo(1);
    assertThat(authorized.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
    assertThat(otherDefinition.total()).isZero();
    assertThat(otherDefinition.items()).isEmpty();
    assertThat(noAccess.total()).isZero();
    assertThat(noAccess.items()).isEmpty();
  }

  @TestTemplate
  public void shouldRespectTenantAuthorization(final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel = createAndSaveCase(rdbmsWriters, b -> b);
    createAndSaveCase(rdbmsWriters, b -> b);
    final var query = CaseQuery.of(q -> q);

    final var authorized =
        reader.search(query, resourceAccessChecksFromTenantIds(caseModel.tenantId()));
    final var otherTenant =
        reader.search(query, resourceAccessChecksFromTenantIds("other-" + nextStringId()));

    assertThat(authorized.total()).isEqualTo(1);
    assertThat(authorized.items().getFirst().caseKey()).isEqualTo(caseModel.caseKey());
    assertThat(otherTenant.total()).isZero();
    assertThat(otherTenant.items()).isEmpty();
  }

  @TestTemplate
  public void shouldReturnNullForUnknownKey(final CamundaRdbmsTestApplication testApplication) {
    final var reader = testApplication.getRdbmsService().getCaseReader();

    assertThat(reader.getByKey(nextKey() + 1_000_000_000L, ResourceAccessChecks.disabled()))
        .isNull();
  }

  @TestTemplate
  public void shouldDeleteCaseAndCascadeStagesByRootProcessInstanceKey(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel =
        createAndSaveCase(
            rdbmsWriters,
            b -> b,
            createStage(0, "A", CaseStageState.ACTIVE, "B"),
            createStage(0, "B", CaseStageState.NOT_STARTED));
    final var other = createAndSaveCase(rdbmsWriters, b -> b);

    final var deleted =
        rdbmsWriters
            .getCaseWriter()
            .deleteRootProcessInstanceRelatedData(List.of(caseModel.rootProcessInstanceKey()), 100);

    assertThat(deleted).isEqualTo(1);
    assertThat(reader.getByKey(caseModel.caseKey(), ResourceAccessChecks.disabled())).isNull();
    assertThat(reader.getByKey(other.caseKey(), ResourceAccessChecks.disabled())).isNotNull();

    // The stage rows are gone as well: re-inserting the same stage keys must not collide
    final var writer = rdbmsWriters.getCaseWriter();
    writer.create(caseModel);
    writer.createStage(createStage(caseModel.caseKey(), "A", CaseStageState.NOT_STARTED, "B"));
    rdbmsWriters.flush();
    final var recreated = getByKey(reader, caseModel.caseKey());
    assertThat(recreated.stages()).extracting(CaseStageEntity::elementId).containsExactly("A");
  }

  @TestTemplate
  public void shouldDeleteCaseByProcessInstanceKey(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var caseModel =
        createAndSaveCase(rdbmsWriters, b -> b, createStage(0, "A", CaseStageState.ACTIVE, "B"));

    final var deleted =
        rdbmsWriters
            .getCaseWriter()
            .deleteProcessInstanceRelatedData(List.of(caseModel.processInstanceKey()), 100);

    assertThat(deleted).isEqualTo(1);
    assertThat(reader.getByKey(caseModel.caseKey(), ResourceAccessChecks.disabled())).isNull();
  }

  @TestTemplate
  public void shouldStoreTitleAndBusinessIdWith256Characters(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var title = generateRandomString(256);
    final var businessId = generateRandomString(256);

    final var caseModel =
        createAndSaveCase(rdbmsWriters, b -> b.title(title).businessId(businessId));

    final var entity = getByKey(reader, caseModel.caseKey());
    assertThat(entity.title()).hasSize(256).isEqualTo(title);
    assertThat(entity.businessId()).hasSize(256).isEqualTo(businessId);

    final var newBusinessId = generateRandomString(256);
    rdbmsWriters.getCaseWriter().updateBusinessId(caseModel.caseKey(), newBusinessId);
    rdbmsWriters.flush();
    assertThat(getByKey(reader, caseModel.caseKey()).businessId()).isEqualTo(newBusinessId);
  }

  private static CaseEntity getByKey(final CaseDbReader reader, final long caseKey) {
    final var entity = reader.getByKey(caseKey, ResourceAccessChecks.disabled());
    assertThat(entity).isNotNull();
    return entity;
  }

  private static SearchQueryResult<CaseEntity> search(
      final CaseDbReader reader,
      final Function<CaseFilter.Builder, ObjectBuilder<CaseFilter>> filter) {
    return reader.search(CaseQuery.of(q -> q.filter(filter)), ResourceAccessChecks.disabled());
  }

  /**
   * Three cases in one tenant: {@code withReview} has review=ACTIVE and approve=COMPLETED, a second
   * has only draft=NOT_STARTED, and a third has no stages.
   */
  private static StageFilterFixture saveStageFilterFixture(
      final CamundaRdbmsTestApplication testApplication) {
    final var rdbmsWriters = testApplication.getRdbmsService().createWriter(PARTITION_ID);
    final var reader = testApplication.getRdbmsService().getCaseReader();
    final var tenantId = "tenant-" + nextStringId();
    final CaseDbModel withReview =
        createAndSaveCase(
            rdbmsWriters,
            b -> b.tenantId(tenantId),
            createStage(0, "review", CaseStageState.ACTIVE, "approve"),
            createStage(0, "approve", CaseStageState.COMPLETED));
    createAndSaveCase(
        rdbmsWriters,
        b -> b.tenantId(tenantId),
        createStage(0, "draft", CaseStageState.NOT_STARTED));
    createAndSaveCase(rdbmsWriters, b -> b.tenantId(tenantId));
    return new StageFilterFixture(reader, tenantId, withReview.caseKey());
  }

  private record StageFilterFixture(CaseDbReader reader, String tenantId, Long withReview) {}
}
