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

import org.apache.flink.kubernetes.operator.utils.IngressUtils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.fabric8.kubernetes.api.model.GenericKubernetesResource;
import io.fabric8.kubernetes.api.model.networking.v1.Ingress;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.ResourceDefinitionContext;

import java.util.List;
import java.util.Map;

import static org.apache.flink.kubernetes.operator.api.utils.BaseTestUtils.TEST_DEPLOYMENT_NAME;
import static org.apache.flink.kubernetes.operator.api.utils.BaseTestUtils.TEST_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Routing resources and synthetic Gateway status for blue-green controller tests. */
final class BlueGreenRoutingTestFixture {

    static final String REST_SVC_NAME_SUFFIX = "-rest";
    static final String GATEWAY_GROUP = "gateway.networking.k8s.io";
    static final String GATEWAY_NAME = "flink-gateway";
    static final String GATEWAY_NAMESPACE = "gateways";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final ResourceDefinitionContext HTTP_ROUTE =
            new ResourceDefinitionContext.Builder()
                    .withGroup(GATEWAY_GROUP)
                    .withVersion("v1")
                    .withKind("HTTPRoute")
                    .withPlural("httproutes")
                    .withNamespaced(true)
                    .build();

    private final KubernetesClient kubernetesClient;

    BlueGreenRoutingTestFixture(KubernetesClient kubernetesClient) {
        this.kubernetesClient = kubernetesClient;
    }

    void assertIngressPointsToService(String expectedServiceName) {
        if (IngressUtils.ingressInNetworkingV1(kubernetesClient)) {
            Ingress ingress = getIngressV1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE);
            assertNotNull(ingress);
            assertEquals(
                    expectedServiceName,
                    ingress.getSpec()
                            .getRules()
                            .get(0)
                            .getHttp()
                            .getPaths()
                            .get(0)
                            .getBackend()
                            .getService()
                            .getName());
        } else {
            io.fabric8.kubernetes.api.model.networking.v1beta1.Ingress ingressV1beta1 =
                    getIngressV1beta1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE);
            assertNotNull(ingressV1beta1);
            assertEquals(
                    expectedServiceName,
                    ingressV1beta1
                            .getSpec()
                            .getRules()
                            .get(0)
                            .getHttp()
                            .getPaths()
                            .get(0)
                            .getBackend()
                            .getServiceName());
        }
    }

    void assertIngressDoesNotExist() {
        if (IngressUtils.ingressInNetworkingV1(kubernetesClient)) {
            assertNull(getIngressV1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE));
        } else {
            assertNull(getIngressV1beta1(TEST_DEPLOYMENT_NAME, TEST_NAMESPACE));
        }
    }

    private Ingress getIngressV1(String name, String namespace) {
        return kubernetesClient
                .network()
                .v1()
                .ingresses()
                .inNamespace(namespace)
                .withName(name)
                .get();
    }

    private io.fabric8.kubernetes.api.model.networking.v1beta1.Ingress getIngressV1beta1(
            String name, String namespace) {
        return kubernetesClient
                .network()
                .v1beta1()
                .ingresses()
                .inNamespace(namespace)
                .withName(name)
                .get();
    }

    GenericKubernetesResource getHttpRoute() {
        return kubernetesClient
                .genericKubernetesResources(HTTP_ROUTE)
                .inNamespace(TEST_NAMESPACE)
                .withName(TEST_DEPLOYMENT_NAME)
                .get();
    }

    GenericKubernetesResource assertHttpRouteBackend(String clusterId) {
        var route = getHttpRoute();
        assertThat(route).isNotNull();
        var spec = httpRouteSpec(route);
        assertThat(spec.path("rules")).hasSize(1);
        assertThat(spec.at("/rules/0/backendRefs")).hasSize(1);
        assertThat(spec.at("/rules/0/backendRefs/0/name").asText())
                .isEqualTo(clusterId + REST_SVC_NAME_SUFFIX);
        return route;
    }

    JsonNode httpRouteSpec(GenericKubernetesResource route) {
        return OBJECT_MAPPER.valueToTree(route.getAdditionalProperties().get("spec"));
    }

    long setMockRouteGeneration(GenericKubernetesResource route, long generation) {
        // Keep the generation explicit when publishing synthetic Gateway status.
        route.getMetadata().setGeneration(generation);
        return kubernetesClient.resource(route).update().getMetadata().getGeneration();
    }

    void setHttpRouteStatus(
            long generation, String controllerName, String sectionName, boolean resolvedRefs) {
        var route = getHttpRoute();
        route.setAdditionalProperty(
                "status",
                Map.of(
                        "parents",
                        List.of(
                                Map.of(
                                        "parentRef",
                                        Map.of(
                                                "group", GATEWAY_GROUP,
                                                "kind", "Gateway",
                                                "name", GATEWAY_NAME,
                                                "namespace", GATEWAY_NAMESPACE,
                                                "sectionName", sectionName),
                                        "controllerName",
                                        controllerName,
                                        "conditions",
                                        List.of(
                                                Map.of(
                                                        "type", "Accepted",
                                                        "status", "True",
                                                        "observedGeneration", generation),
                                                Map.of(
                                                        "type",
                                                        "ResolvedRefs",
                                                        "status",
                                                        resolvedRefs ? "True" : "False",
                                                        "observedGeneration",
                                                        generation))))));
        kubernetesClient.resource(route).updateStatus();
    }
}
