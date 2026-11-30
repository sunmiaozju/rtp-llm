package org.flexlb.dao.route;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.flexlb.config.ConfigValidationException;
import org.flexlb.config.ModelMetaConfig;
import org.flexlb.dao.loadbalance.Request;
import org.flexlb.dao.loadbalance.StrategyErrorType;
import org.flexlb.discovery.ServiceDiscoveryType;
import org.flexlb.service.config.parser.ModelServiceConfigParser;
import org.flexlb.util.JsonUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ServiceRouteTest {
    private static final String ROUTE_JSON = """
            {
              "prefill_endpoint": {
                "address": "com.aicheng.whale.pre.deepseek_dp_tp_test",
                "protocol": "http",
                "path": "/"
              },
              "decode_endpoint": {
                "address": "com.aicheng.whale.pre.test_pd_gang2.decode",
                "protocol": "http",
                "path": "/"
              },
              "role_endpoints": [{
                "group": "ea119_PPU_ZW810E_16TP_decode64",
                "prefill_endpoint": {
                  "address": "com.aicheng.whale.pre.deepseek_dp_tp_test",
                  "protocol": "http",
                  "path": "/"
                },
                "decode_endpoint": {
                  "address": "com.aicheng.whale.pre.test_pd_gang2.decode",
                  "protocol": "http",
                  "path": "/"
                }
              }]
            }
            """;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void parsesAllDecodeBucketEndpointsUnderOneRole() {
        var route = ModelServiceConfigParser.parse("""
                {"role_endpoints":[{"group":"inference",
                  "prefill_endpoint":{"address":"prefill","discovery":{"type":"vipserver"}},
                  "decode_buckets":[
                    {"name":"short","constraints":[{"type":"INPUT_TOKENS","max":8192}],
                     "endpoint":{"address":"d-short","discovery":{"type":"vipserver"}}},
                    {"name":"medium","constraints":[{"type":"INPUT_TOKENS","min":8192},{"type":"INPUT_TOKENS","max":16384}],
                     "endpoint":{"address":"d-medium","discovery":{"type":"vipserver"}}},
                    {"name":"long","endpoint":{"address":"d-long","discovery":{"type":"vipserver"}}}
                ]}]}
                """);
        var config = new ModelMetaConfig(route);

        assertEquals(List.of(RoleType.PREFILL, RoleType.DECODE), route.getRoleEndpoints().getFirst().getRoleTypes());
        assertEquals(Set.of(RoleType.PREFILL, RoleType.DECODE), config.getRequiredRoles());
        var endpoints = route.getRoleEndpoints(RoleType.DECODE);
        assertEquals(List.of("d-short", "d-medium", "d-long"), endpoints.stream().map(Endpoint::getAddress).toList());
        assertEquals(List.of("inference", "inference", "inference"),
                endpoints.stream().map(Endpoint::getGroup).toList());
        assertEquals(List.of("prefill", "d-short", "d-medium", "d-long"),
                route.getAllEndpoints().stream().map(Endpoint::getAddress).toList());
        assertEquals(endpoints, config.decodeBuckets().stream().map(EndpointBucket::getEndpoint).toList());
        assertEquals(endpoints,
                config.endpointsWithGroup(RoleType.DECODE).stream().map(pair -> pair.getRight()).toList());
        Request request = new Request();
        var shortInputs = config.decodeBuckets().getFirst().getConstraints().getFirst();
        var mediumInputs = config.decodeBuckets().get(1).getConstraints();
        assertEquals(2, mediumInputs.size());
        assertEquals("INPUT_TOKENS", shortInputs.getType());
        request.setSeqLen(8191);
        assertFalse(mediumInputs.getFirst().matches(request));
        request.setSeqLen(8192);
        assertTrue(shortInputs.matches(request));
        assertTrue(mediumInputs.getFirst().matches(request));
        request.setSeqLen(16384);
        assertFalse(shortInputs.matches(request));
        assertTrue(mediumInputs.getLast().matches(request));
        request.setSeqLen(16385);
        assertFalse(mediumInputs.getLast().matches(request));
        assertTrue(config.decodeBuckets().getLast().getConstraints().isEmpty());
    }

    @Test
    void roundTripsBucketWithOneDiscriminatorPerConstraint() throws Exception {
        var route = ModelServiceConfigParser.parse("""
                {"role_endpoints":[{"decode_buckets":[
                  {"name":"short","constraints":[{"type":"INPUT_TOKENS","min":1},{"type":"INPUT_TOKENS","max":8}],
                   "endpoint":{}},
                  {"name":"long","constraints":[],"endpoint":{}}
                ]}]}
                """);
        var bucket = route.getRoleEndpoints().getFirst().getDecodeBuckets().getFirst();
        String json = objectMapper.writeValueAsString(bucket);
        EndpointBucket restored = objectMapper.readerFor(EndpointBucket.class)
                .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readValue(json);
        assertEquals("short", restored.getName());
        assertEquals(bucket.getConstraints(), restored.getConstraints());
        for (var constraint : restored.getConstraints()) {
            assertEquals("INPUT_TOKENS", constraint.getType());
        }
    }

    @Test
    void legacyAndFusedConfigurationsHaveNoExplicitDecodeBuckets() {
        var legacy = new ModelMetaConfig(ModelServiceConfigParser.parse(ROUTE_JSON));
        assertTrue(legacy.decodeBuckets().isEmpty());
        assertTrue(legacy.getRequiredRoles().contains(RoleType.DECODE));
        assertStandardRoute(legacy.getServiceRoute());

        var fusion = ModelServiceConfigParser.parse("""
                {"role_endpoints":[{"pd_fusion_endpoint":{"address":"pd"}}]}
                """);
        assertTrue(new ModelMetaConfig(fusion).decodeBuckets().isEmpty());
    }

    @Test
    void rejectsLegacyDecodeEndpointAlongsideBuckets() {
        var failure = assertThrows(ConfigValidationException.class, () -> ModelServiceConfigParser.parse("""
                {"role_endpoints":[{"decode_endpoint":{"address":"old"},
                  "decode_buckets":[{"name":"default","endpoint":{"address":"new"}}]}]}
                """));
        assertTrue(failure.getMessage().contains("decode_endpoint"));
        assertTrue(failure.getMessage().contains("decode_buckets"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            [] | decode_buckets
            [{"name":"default"}] | decode_buckets[0].endpoint
            [{"endpoint":{}}] | decode_buckets[0].name
            [{"name":"   ","endpoint":{}}] | decode_buckets[0].name
            [{"name":"short","constraints":[{"type":"INPUT_TOKENS","max":8}],"endpoint":{}},{"name":"short","endpoint":{}}] | decode_buckets[1].name
            [{"name":"a","max_seq_len_exclusive":8,"endpoint":{}}] | max_seq_len_exclusive
            [{"name":"a","constraint":{"input_tokens":{"min":8}},"endpoint":{}}] | constraint
            [{"name":"a","constraints":[{"type":"INPUT_TOKENS","min":8}],"endpoint":{}}] | decode_buckets[0].constraints
            [{"name":"a","endpoint":{}},{"name":"b","endpoint":{}}] | decode_buckets[0].constraints
            [{"name":"a","constraints":[],"endpoint":{}},{"name":"b","endpoint":{}}] | decode_buckets[0].constraints
            [{"name":"a","constraints":{"type":"INPUT_TOKENS","min":1},"endpoint":{}},{"name":"b","endpoint":{}}] | constraints
            [{"name":"a","constraints":[{"max":7}],"endpoint":{}},{"name":"b","endpoint":{}}] | missing type id property
            [{"name":"a","constraints":[{"type":"UNKNOWN","max":7}],"endpoint":{}},{"name":"b","endpoint":{}}] | UNKNOWN
            [{"name":"a","constraints":[{"type":"INPUT_TOKENS"}],"endpoint":{}},{"name":"b","endpoint":{}}] | decode_buckets[0].constraints[0]
            [{"name":"a","constraints":[{"type":"INPUT_TOKENS","min":-1}],"endpoint":{}},{"name":"b","endpoint":{}}] | constraints[0].min
            [{"name":"a","constraints":[{"type":"INPUT_TOKENS","min":1},{"type":"INPUT_TOKENS","max":-1}],"endpoint":{}},{"name":"b","endpoint":{}}] | decode_buckets[0].constraints[1].max
            [{"name":"a","constraints":[{"type":"INPUT_TOKENS","min":8,"max":7}],"endpoint":{}},{"name":"b","endpoint":{}}] | min must not exceed max
            """)
    void rejectsInvalidDecodeBucketTopology(String buckets, String field) {
        var failure = assertThrows(ConfigValidationException.class,
                () -> ModelServiceConfigParser.parse("{\"role_endpoints\":[{\"decode_buckets\":" + buckets + "}]}"));
        assertTrue(failure.getMessage().contains(field), failure::getMessage);
    }

    @Test
    void testConfigLoader() throws Exception {
        assertStandardRoute(objectMapper.readValue(ROUTE_JSON, ServiceRoute.class));
    }

    @Test
    void serializesRoleEndpointsUnderItsWireName() throws Exception {
        ServiceRoute route = objectMapper.readValue(ROUTE_JSON, ServiceRoute.class);

        var json = objectMapper.valueToTree(route);

        assertTrue(json.has("role_endpoints"));
        assertFalse(json.has("roleEndpoints"));
        assertStandardRoute(objectMapper.treeToValue(json, ServiceRoute.class));
    }

    @Test
    void ignoresLegacyServiceIdWithoutSerializingIt() {
        ServiceRoute route =
                ModelServiceConfigParser.parse(ROUTE_JSON.replaceFirst("\\{", "{\"service_id\":\"legacy-service\","));

        assertStandardRoute(route);
        assertFalse(JsonUtils.strictValueToTree(route).has("service_id"));
    }

    private static void assertStandardRoute(ServiceRoute serviceRoute) {
        assertEquals(1, serviceRoute.getRoleEndpoints().size());
        GroupRoleEndpoint roleEndpoint = serviceRoute.getRoleEndpoints().getFirst();
        assertEquals("ea119_PPU_ZW810E_16TP_decode64", roleEndpoint.getGroup());
        Endpoint prefillEndpoint = new Endpoint();
        prefillEndpoint.setAddress("com.aicheng.whale.pre.deepseek_dp_tp_test");
        prefillEndpoint.setProtocol("http");
        prefillEndpoint.setPath("/");
        prefillEndpoint.setGroup("ea119_PPU_ZW810E_16TP_decode64");
        assertEquals(prefillEndpoint, roleEndpoint.getPrefillEndpoint());
        Endpoint decodeEndpoint = new Endpoint();
        decodeEndpoint.setAddress("com.aicheng.whale.pre.test_pd_gang2.decode");
        decodeEndpoint.setProtocol("http");
        decodeEndpoint.setPath("/");
        decodeEndpoint.setGroup("ea119_PPU_ZW810E_16TP_decode64");
        assertEquals(decodeEndpoint, roleEndpoint.getDecodeEndpoint());
    }

    @Test
    void resolvesRoleEndpointsAcrossGroupsWithoutAModelIdentifier() {
        ServiceRoute route = ModelServiceConfigParser.parse("""
                {"role_endpoints":[
                  {"group":"g1","prefill_endpoint":{"address":"p1"},"decode_endpoint":{"address":"d1"}},
                  {"group":"g2","prefill_endpoint":{"address":"p2"}}
                ]}
                """);
        ModelMetaConfig config = new ModelMetaConfig(route);

        var prefill = config.endpointsWithGroup(RoleType.PREFILL);
        assertEquals(List.of("g1", "g2"), prefill.stream().map(pair -> pair.getLeft()).toList());
        assertEquals(List.of("p1", "p2"), prefill.stream().map(pair -> pair.getRight().getAddress()).toList());
        assertEquals(Set.of(RoleType.DECODE, RoleType.PREFILL), config.getRequiredRoles());
        assertThrows(UnsupportedOperationException.class, () -> config.getRequiredRoles().remove(RoleType.PREFILL));
        assertTrue(config.endpointsWithGroup(RoleType.ENCODER).isEmpty());
        assertTrue(config.endpointsWithGroup(null).isEmpty());
        var decode = config.endpointsWithGroup(RoleType.DECODE);
        assertEquals("d1", decode.getFirst().getRight().getAddress());
        assertNull(decode.getLast().getRight());

        prefill.clear();
        assertEquals(2, config.endpointsWithGroup(RoleType.PREFILL).size());
    }

    @Test
    void should_load_pd_fusion_and_vit_endpoints() throws Exception {
        String json = """
                {
                  "role_endpoints": [{
                    "group": "g1",
                    "pd_fusion_endpoint": {"address": "pd", "protocol": "http", "path": "/"},
                    "vit_endpoint": {"address": "vit", "protocol": "http", "path": "/"}
                  }]
                }
                """;

        ServiceRoute serviceRoute = objectMapper.readValue(json, ServiceRoute.class);

        assertTrue(serviceRoute.getAllRoleTypes().containsAll(List.of(RoleType.PDFUSION, RoleType.VIT)));
        assertEquals(1, serviceRoute.getRoleEndpoints(RoleType.PDFUSION).size());
        assertEquals(1, serviceRoute.getRoleEndpoints(RoleType.VIT).size());
    }

    @Test
    void should_load_encoder_endpoint_as_independent_role() throws Exception {
        String json = """
                {
                  "role_endpoints": [{
                    "group": "g1",
                    "encoder_endpoint": {"address": "encoder", "protocol": "http", "path": "/"},
                    "vit_endpoint": {"address": "vit", "protocol": "http", "path": "/"}
                  }]
                }
                """;

        ServiceRoute route = objectMapper.readValue(json, ServiceRoute.class);
        ModelMetaConfig config = new ModelMetaConfig(route);

        assertEquals(Set.of(RoleType.VIT, RoleType.ENCODER), config.getRequiredRoles());
        assertEquals("encoder", route.getRoleEndpoints(RoleType.ENCODER).getFirst().getAddress());
        assertEquals("g1", route.getRoleEndpoints(RoleType.ENCODER).getFirst().getGroup());
        assertEquals("vit", route.getRoleEndpoints(RoleType.VIT).getFirst().getAddress());
        assertEquals(RoleType.ENCODER, RoleType.fromString("ENCODER"));
        assertEquals(StrategyErrorType.NO_ENCODER_WORKER, RoleType.ENCODER.getErrorType());
    }

    @Test
    void usesDefaultDashScopeBaseUrlWhenOmitted() throws Exception {
        String json = """
                {
                  "address": "v-test",
                  "discovery": {"type": "dashscope"}
                }
                """;

        Endpoint endpoint = objectMapper.readValue(json, Endpoint.class);

        assertEquals(DiscoveryConfig.DEFAULT_DASHSCOPE_BASE_URL, endpoint.getDiscovery().getBaseUrl());
    }

    @Test
    void loadsKvcmConfigurationWithCodeDefaults() throws Exception {
        String json = """
                {
                  "kvcm": {
                    "address": "v-kvcm",
                    "namespace": "vllm-test-0",
                    "discovery": {"type": "dashscope"}
                  },
                  "role_endpoints": []
                }
                """;

        ServiceRoute serviceRoute = objectMapper.readValue(json, ServiceRoute.class);

        assertNotNull(serviceRoute.getKvcm());
        assertEquals("v-kvcm", serviceRoute.getKvcm().getAddress());
        assertEquals("vllm-test-0", serviceRoute.getKvcm().getNamespace());
        assertEquals("grpc", serviceRoute.getKvcm().toEndpoint().getProtocol());
        assertEquals(KvcmConfig.DEFAULT_BOOTSTRAP_PORT, serviceRoute.getKvcm().getPort());
    }

    private void assertServiceRoute(ServiceRoute serviceRoute) {
        assertEquals(1, serviceRoute.getRoleEndpoints().size());
        assertEquals("ea119_PPU_ZW810E_16TP_decode64", serviceRoute.getRoleEndpoints().getFirst().getGroup());
        assertEquals(vipServerEndpoint("com.aicheng.whale.pre.deepseek_dp_tp_test"),
                serviceRoute.getRoleEndpoints().getFirst().getPrefillEndpoint());
        assertEquals(vipServerEndpoint("com.aicheng.whale.pre.test_pd_gang2.decode"),
                serviceRoute.getRoleEndpoints().getFirst().getDecodeEndpoint());
        assertEquals("ea119_PPU_ZW810E_16TP_decode64",
                serviceRoute.getRoleEndpoints().getFirst().getPrefillEndpoint().getGroup());
        assertEquals("ea119_PPU_ZW810E_16TP_decode64",
                serviceRoute.getRoleEndpoints().getFirst().getDecodeEndpoint().getGroup());
    }

    private Endpoint vipServerEndpoint(String address) {
        DiscoveryConfig discovery = new DiscoveryConfig();
        discovery.setType(ServiceDiscoveryType.VIPSERVER);
        Endpoint endpoint = new Endpoint();
        endpoint.setAddress(address);
        endpoint.setProtocol("http");
        endpoint.setPath("/");
        endpoint.setDiscovery(discovery);
        endpoint.setGroup("ea119_PPU_ZW810E_16TP_decode64");
        return endpoint;
    }
}
