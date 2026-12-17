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

package org.apache.flink.kubernetes.operator.controller.bluegreen;

import org.apache.flink.configuration.RestOptions;
import org.apache.flink.kubernetes.operator.api.FlinkBlueGreenDeployment;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.api.spec.BlueGreenHttpRouteSpec;
import org.apache.flink.kubernetes.operator.api.spec.HttpRouteSpec;
import org.apache.flink.kubernetes.operator.utils.HttpRouteUtils;

import io.fabric8.kubernetes.api.model.gatewayapi.v1.HTTPRoute;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.ParentReference;
import io.fabric8.kubernetes.api.model.gatewayapi.v1.RouteParentStatus;
import io.fabric8.kubernetes.client.KubernetesClient;

import javax.annotation.Nullable;

import java.util.List;
import java.util.Objects;

/** Manages one Gateway API HTTPRoute owned by a blue/green deployment. */
public final class BlueGreenHttpRoute {

    private static final String GROUP = "gateway.networking.k8s.io";
    private static final String GATEWAY = "Gateway";

    private BlueGreenHttpRoute() {}

    public static void remove(BlueGreenContext context) {
        final var parent = context.getBgDeployment();
        final var client = context.getJosdkContext().getClient();
        final var route = get(client, parent);
        if (route != null && HttpRouteUtils.isOwnedBy(route, parent)) {
            client.resource(route).lockResourceVersion().delete();
        }
        context.getDeploymentStatus().setHttpRouteManaged(null);
        context.getDeploymentStatus().setHttpRouteReadyRevision(null);
        // The drain intent records a committed cutover and outlives the route. It is cleared with
        // the other transition markers.
    }

    /** Return the acknowledged revision, never trusting conditions returned by a write. */
    @Nullable
    static String reconcile(BlueGreenContext context, FlinkDeployment target) {
        final var parent = context.getBgDeployment();
        final var spec = parent.getSpec().getHttpRoute();
        final var client = context.getJosdkContext().getClient();
        final var desired = buildRoute(context, target, spec);
        final var route = get(client, parent);
        if (route == null) {
            client.resource(desired).create();
            return null;
        }
        if (!HttpRouteUtils.isOwnedBy(route, parent)) {
            throw new IllegalStateException(
                    "HTTPRoute "
                            + context.getDeploymentName()
                            + " is not controlled by this FlinkBlueGreenDeployment");
        }
        if (route.getMetadata().getDeletionTimestamp() != null) {
            return null;
        }
        if (!desired.getSpec().equals(route.getSpec())) {
            route.setSpec(desired.getSpec());
            client.resource(route).lockResourceVersion().update();
            return null;
        }

        final var generation = route.getMetadata().getGeneration();
        if (generation == null || route.getStatus() == null) {
            return null;
        }
        for (final var status : route.getStatus().getParents()) {
            if (spec.getControllerName().equals(status.getControllerName())
                    && matchesGateway(
                            status.getParentRef(), spec, parent.getMetadata().getNamespace())
                    && confirmed(status, "Accepted", generation)
                    && confirmed(status, "ResolvedRefs", generation)) {
                return route.getMetadata().getUid()
                        + "/"
                        + generation
                        + "/"
                        + spec.getControllerName();
            }
        }
        return null;
    }

    private static HTTPRoute get(KubernetesClient client, FlinkBlueGreenDeployment parent) {
        return client.resources(HTTPRoute.class)
                .inNamespace(parent.getMetadata().getNamespace())
                .withName(parent.getMetadata().getName())
                .get();
    }

    private static boolean matchesGateway(
            ParentReference ref, BlueGreenHttpRouteSpec spec, String namespace) {
        return ref != null
                && GATEWAY.equals(Objects.requireNonNullElse(ref.getKind(), GATEWAY))
                && GROUP.equals(Objects.requireNonNullElse(ref.getGroup(), GROUP))
                && spec.getGatewayName().equals(ref.getName())
                && Objects.requireNonNullElse(spec.getGatewayNamespace(), namespace)
                        .equals(Objects.requireNonNullElse(ref.getNamespace(), namespace))
                && Objects.equals(spec.getSectionName(), ref.getSectionName())
                && ref.getPort() == null;
    }

    private static boolean confirmed(RouteParentStatus status, String type, Long generation) {
        return status.getConditions().stream()
                .anyMatch(
                        condition ->
                                type.equals(condition.getType())
                                        && "True".equals(condition.getStatus())
                                        && generation.equals(condition.getObservedGeneration()));
    }

    private static HTTPRoute buildRoute(
            BlueGreenContext context, FlinkDeployment target, BlueGreenHttpRouteSpec spec) {
        final var parent = context.getBgDeployment();
        final var config =
                context.getCtxFactory()
                        .getResourceContext(target, context.getJosdkContext())
                        .getDeployConfig(target.getSpec());
        final var gateway =
                HttpRouteSpec.ParentReference.builder()
                        .name(spec.getGatewayName())
                        .namespace(spec.getGatewayNamespace())
                        .sectionName(spec.getSectionName())
                        .build();
        final var routeSpec =
                HttpRouteSpec.builder()
                        .parentRefs(List.of(gateway))
                        .hostnames(spec.getHostnames())
                        .build();
        return HttpRouteUtils.buildHttpRoute(
                parent,
                routeSpec,
                target.getMetadata().getName() + "-rest",
                config.get(RestOptions.PORT));
    }
}
