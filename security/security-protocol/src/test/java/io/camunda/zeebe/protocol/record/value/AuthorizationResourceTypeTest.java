/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.protocol.record.value;

import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.BUSINESS_VALUE;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.CATALOG;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.CATALOG_ASSET;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.CLUSTER;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.COMMENT;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.COMPONENT;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.CREDENTIAL;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.ENVIRONMENT;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.FILE;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.FILE_VERSION;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.GIT_SYNC;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.ORGANIZATION;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.PROCESS_DEFINITION;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.PROJECT;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.PROJECT_SNAPSHOT;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.UNSPECIFIED;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.WORKSPACE;
import static io.camunda.zeebe.protocol.record.value.AuthorizationResourceType.WORKSPACE_MEMBERSHIP;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

final class AuthorizationResourceTypeTest {

  @Test
  void shouldNotSupportTheTypesTheOrchestrationClusterDoesNotUse() {
    // when a resource type is added to the catalogue, decide whether the Orchestration Cluster
    // supports it and, if so, add it to AuthorizationResourceType.SUPPORTED
    assertThat(
            Arrays.stream(AuthorizationResourceType.values()).filter(type -> !type.isSupported()))
        .containsExactlyInAnyOrder(
            UNSPECIFIED,
            BUSINESS_VALUE,
            CATALOG,
            CATALOG_ASSET,
            CLUSTER,
            COMMENT,
            CREDENTIAL,
            ENVIRONMENT,
            FILE,
            FILE_VERSION,
            GIT_SYNC,
            ORGANIZATION,
            PROJECT,
            PROJECT_SNAPSHOT,
            WORKSPACE,
            WORKSPACE_MEMBERSHIP);
  }

  @Test
  void shouldProvideExactlyTheSupportedTypesToUsers() {
    assertThat(AuthorizationResourceType.getUserProvidedResourceTypes())
        .allMatch(AuthorizationResourceType::isSupported)
        .contains(PROCESS_DEFINITION, COMPONENT)
        .hasSize(
            (int)
                Arrays.stream(AuthorizationResourceType.values())
                    .filter(AuthorizationResourceType::isSupported)
                    .count());
  }

  @Test
  void shouldExcludeUnsupportedTypesFromResourcePermissionsMap() {
    assertThat(AuthorizationResourceType.buildResourcePermissionsMap().keySet())
        .doesNotContainAnyElementsOf(
            Arrays.stream(AuthorizationResourceType.values())
                .filter(type -> !type.isSupported())
                .map(Enum::name)
                .collect(Collectors.toList()));
  }

  @Test
  void shouldNotSupportThePermissionsNoSupportedResourceTypeAllows() {
    assertThat(Arrays.stream(PermissionType.values()).filter(type -> !type.isSupported()))
        .containsExactlyInAnyOrder(
            PermissionType.DEPLOY,
            PermissionType.EXECUTE,
            PermissionType.PURGE,
            PermissionType.READ_INVITATION,
            PermissionType.REQUEST_REVIEW,
            PermissionType.SHARE,
            PermissionType.SUBMIT_REVIEW);
  }
}
