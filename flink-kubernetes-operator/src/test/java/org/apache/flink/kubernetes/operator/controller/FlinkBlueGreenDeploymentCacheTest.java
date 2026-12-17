/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.kubernetes.operator.controller;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.operator.TestUtils;
import org.apache.flink.kubernetes.operator.TestingFlinkResourceContextFactory;
import org.apache.flink.kubernetes.operator.TestingFlinkService;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.BlueGreenHttpRouteSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkBlueGreenDeploymentSpec;
import org.apache.flink.kubernetes.operator.api.spec.FlinkDeploymentTemplateSpec;
import org.apache.flink.kubernetes.operator.api.status.FlinkBlueGreenDeploymentState;
import org.apache.flink.kubernetes.operator.api.status.FlinkBlueGreenDeploymentStatus;
import org.apache.flink.kubernetes.operator.api.status.ReconciliationState;
import org.apache.flink.kubernetes.operator.config.FlinkConfigManager;
import org.apache.flink.kubernetes.operator.metrics.MetricManager;
import org.apache.flink.kubernetes.operator.utils.StatusRecorder;

import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRoute;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ControllerConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;

import static org.apache.flink.kubernetes.operator.api.utils.BaseTestUtils.TEST_DEPLOYMENT_NAME;
import static org.apache.flink.kubernetes.operator.api.utils.BaseTestUtils.TEST_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;

/** Verifies cache consistency across parent snapshots delivered by child events. */
@EnableKubernetesMockClient(crud = true)
class FlinkBlueGreenDeploymentCacheTest {

    private static final String INTERVAL = "kubernetes.operator.reconcile.interval";
    private KubernetesClient client;
    private KubernetesMockServer mockServer;
    private Context<FlinkBlueGreenDeployment> context;
    private FlinkBlueGreenDeploymentController controller;
    private final RecordingStatusRecorder recorder = new RecordingStatusRecorder();

    @BeforeEach
    void setup() {
        final var service = new TestingFlinkService(client);
        context = service.getContext();
        final var configuration = new Configuration();
        final var config = new FlinkConfigManager(configuration);
        final var factory =
                new TestingFlinkResourceContextFactory(
                        config, TestUtils.createTestMetricGroup(configuration), service, null);
        controller = new FlinkBlueGreenDeploymentController(factory, config, recorder);
    }

    @Test
    void staleOptOutCannotDeleteNewRouteOrRollBackChild() throws Exception {
        final var before = activeParent();
        final var enabled = enableRoute(before);
        final var route = route();
        final var child = child();
        assertThat(route).isNotNull();
        assertThat(child.getSpec().getFlinkConfiguration().get(INTERVAL).asText())
                .isEqualTo("100 SECONDS");
        assertThat(enabled.getStatus().getHttpRouteManaged()).isTrue();

        assertThat(before.getMetadata().getGeneration())
                .isLessThan(enabled.getMetadata().getGeneration());
        controller.reconcile(before, context);
        assertThat(route()).isEqualTo(route);
        assertThat(child()).isEqualTo(child);
        assertThat(client.resource(enabled).get().getStatus()).isEqualTo(enabled.getStatus());
    }

    @Test
    void staleEnableCannotRecreateRouteAfterOptOut() throws Exception {
        final var enabled = enableRoute(activeParent());
        final var disabled = client.resource(enabled).get();
        disabled.getSpec().setHttpRoute(null);
        disabled.getMetadata().setGeneration(3L);
        controller.reconcile(client.resource(disabled).update(), context);
        assertThat(route()).isNull();

        final var requests = mockServer.getRequestCount();
        controller.reconcile(enabled, context);
        assertThat(mockServer.getRequestCount()).isEqualTo(requests);
        assertThat(route()).isNull();
        assertThat(client.resource(disabled).get().getStatus().getHttpRouteManaged()).isNull();
    }

    @Test
    void sameGenerationStillRestoresStatusAndReconciles() throws Exception {
        final var enabled = enableRoute(activeParent());
        client.resource(route()).delete();
        enabled.setStatus(null);
        controller.reconcile(enabled, context);
        assertThat(enabled.getStatus().getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        assertThat(enabled.getStatus().getHttpRouteManaged()).isTrue();
        assertThat(route()).isNotNull();
    }

    @Test
    void recreatedParentCanStartAtLowerGenerationAndSurviveLateDelete() throws Exception {
        final var old = enableRoute(activeParent());
        client.resource(old).delete();
        final var replacement = createParent();
        assertThat(replacement.getMetadata().getUid()).isNotEqualTo(old.getMetadata().getUid());
        controller.reconcile(replacement, context);
        assertThat(replacement.getStatus().getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.INITIALIZING_BLUE);
        assertThat(replacement.getStatus().getHttpRouteManaged()).isNull();
        final var requests = mockServer.getRequestCount();
        controller.reconcile(old, deletionContext());
        assertThat(mockServer.getRequestCount()).isEqualTo(requests);
        assertThat(recorder.size()).isOne();
    }

    @Test
    void deletionEvictsStatusWithoutReconcilingChildren() throws Exception {
        final var parent = activeParent();
        assertThat(recorder.size()).isOne();
        final var requests = mockServer.getRequestCount();
        assertThat(controller.reconcile(parent, deletionContext()).isNoUpdate()).isTrue();
        assertThat(recorder.size()).isZero();
        assertThat(mockServer.getRequestCount()).isEqualTo(requests);
        assertThat(
                        FlinkBlueGreenDeploymentController.class
                                .getAnnotation(ControllerConfiguration.class)
                                .triggerReconcilerOnAllEvents())
                .isTrue();
    }

    @Test
    void terminatingParentDoesNotReconcile() throws Exception {
        final var parent = activeParent();
        parent.getMetadata().setDeletionTimestamp(Instant.now().toString());
        final var requests = mockServer.getRequestCount();
        assertThat(controller.reconcile(parent, context).isNoUpdate()).isTrue();
        assertThat(mockServer.getRequestCount()).isEqualTo(requests);
    }

    private FlinkBlueGreenDeployment createParent() {
        final var app = TestUtils.buildApplicationCluster();
        final var parent = new FlinkBlueGreenDeployment();
        parent.setMetadata(app.getMetadata());
        parent.getMetadata().setGeneration(1L);
        parent.setSpec(
                new FlinkBlueGreenDeploymentSpec(
                        Map.of(),
                        null,
                        FlinkDeploymentTemplateSpec.builder().spec(app.getSpec()).build()));
        return client.resource(parent).create();
    }

    private FlinkBlueGreenDeployment activeParent() throws Exception {
        final var parent = createParent();
        controller.reconcile(parent, context);
        controller.reconcile(parent, context);
        return finishDeployment(parent);
    }

    private FlinkBlueGreenDeployment finishDeployment(FlinkBlueGreenDeployment parent)
            throws Exception {
        final var child = child();
        child.getStatus().getJobStatus().setState(JobStatus.RUNNING);
        final var reconciliation = child.getStatus().getReconciliationStatus();
        reconciliation.setState(ReconciliationState.DEPLOYED);
        reconciliation.serializeAndSetLastReconciledSpec(child.getSpec(), child);
        reconciliation.markReconciledSpecAsStable();
        client.resource(child).update();
        controller.reconcile(parent, context);
        assertThat(parent.getStatus().getBlueGreenState())
                .isEqualTo(FlinkBlueGreenDeploymentState.ACTIVE_BLUE);
        return parent;
    }

    private FlinkBlueGreenDeployment enableRoute(FlinkBlueGreenDeployment before) throws Exception {
        final var parent = client.resource(before).get();
        final var route = new BlueGreenHttpRouteSpec();
        route.setGatewayName("flink-gateway");
        route.setControllerName("example.com/gateway-controller");
        parent.getSpec().setHttpRoute(route);
        parent.getSpec()
                .getTemplate()
                .getSpec()
                .getFlinkConfiguration()
                .put(INTERVAL, "100 SECONDS");
        parent.getMetadata().setGeneration(2L);
        final var enabled = client.resource(parent).update();
        controller.reconcile(enabled, context);
        return finishDeployment(enabled);
    }

    private FlinkDeployment child() {
        return client.resources(FlinkDeployment.class)
                .inNamespace(TEST_NAMESPACE)
                .withName(TEST_DEPLOYMENT_NAME + "-blue")
                .get();
    }

    private HTTPRoute route() {
        return client.resources(HTTPRoute.class)
                .inNamespace(TEST_NAMESPACE)
                .withName(TEST_DEPLOYMENT_NAME)
                .get();
    }

    private Context<FlinkBlueGreenDeployment> deletionContext() {
        return new TestUtils.TestingContext<>() {
            @Override
            public KubernetesClient getClient() {
                return client;
            }

            @Override
            public boolean isPrimaryResourceDeleted() {
                return true;
            }
        };
    }

    private static class RecordingStatusRecorder
            extends StatusRecorder<FlinkBlueGreenDeployment, FlinkBlueGreenDeploymentStatus> {
        RecordingStatusRecorder() {
            super(new MetricManager<>(), (resource, status) -> {});
        }

        int size() {
            return statusCache.size();
        }
    }
}
