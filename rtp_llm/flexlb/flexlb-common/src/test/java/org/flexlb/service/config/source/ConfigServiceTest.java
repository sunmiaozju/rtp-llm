package org.flexlb.service.config.source;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.flexlb.config.ConfigService;
import org.flexlb.config.DispatcherConfig;
import org.flexlb.config.FlexlbConfig;
import org.flexlb.config.KvcmCacheMatchingConfig;
import org.flexlb.config.LocalSyncCacheMatchingConfig;
import org.flexlb.config.QueueOrderingConfig;
import org.flexlb.config.VictimStage;
import org.flexlb.enums.LogLevel;
import org.flexlb.service.config.ConfigSource;
import org.flexlb.service.config.merger.FlexlbConfigMerger;
import org.flexlb.service.config.parser.StandardConfigDocumentParser;
import org.flexlb.service.config.parser.V0ConfigDocumentParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import uk.org.webcompere.systemstubs.environment.EnvironmentVariables;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfigServiceTest {

    private ConfigService configService;

    @AfterEach
    void closeConfigService() {
        if (configService != null) {
            configService.close();
        }
    }

    @Test
    void loadsEnabledConfigSourcesByPriority() {
        EnvironmentConfigSource environmentSource = environmentSource(Map.of(
                "FLEXLB_CONFIG", """
                        {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},"observability":{"logging":{"level":"error"}}}
                        """));
        FakeConfigSource nacosSource = new FakeConfigSource(
                "Nacos",
                200,
                """
                        {
                          "schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                          "dispatcher":{"type":"NON_BATCH_V2"},
                          "observability":{"logging":{"level":"warn"}}
                        }
                        """);

        ConfigService service = createService(List.of(nacosSource, environmentSource));

        assertThat(service.loadBalanceConfig().getDispatcher().typeName()).isEqualTo("NON_BATCH_V2");
        assertThat(service.loadBalanceConfig().getObservability()
                .getLogging().getLevel()).isEqualTo(LogLevel.WARN);
    }

    @Test
    void doesNotLoadUnregisteredConfigSources() {
        FakeConfigSource unregisteredSource = new FakeConfigSource("unregistered", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},"dispatcher":{"type":"NON_BATCH_V2"}}
                """);

        ConfigService service = createService(List.of(environmentSource(Map.of())));

        assertThat(unregisteredSource.loaded).isFalse();
        assertThat(service.loadBalanceConfig().getDispatcher().typeName()).isEqualTo("NON_BATCH_V2");
    }

    @Test
    void failsFastWhenInitialSourceReadFails() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                new IllegalStateException("Nacos unavailable"));

        assertThatThrownBy(() -> createService(List.of(
                environmentSource(Map.of()),
                source)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Failed to initialize FlexLB configuration from Nacos")
                .hasRootCauseMessage("Nacos unavailable");
        assertThat(source.closed).isTrue();
    }

    @Test
    void rejectsMissingOrBlankInitialContent() {
        assertInvalidInitialContent(null, "must not be null or blank");
        assertInvalidInitialContent("  ", "must not be null or blank");
    }

    @Test
    void rejectsEmptyV0ObjectWithoutQueueing() {
        assertInvalidInitialContent("{}", "V0 configuration requires enableQueueing=true");
    }

    @Test
    void failsFastForInvalidInitialContent() {
        assertInvalidInitialContent("[]", "must be a JSON object");
        assertInvalidInitialContent(
                "{\"schemaVersion\":3,\"scheduler\":{\"type\":\"INVALID\"}}",
                "Cannot deserialize value");
    }

    @Test
    void ignoresOnlyExplicitlyRemovedFieldsAtStartupAndOnUpdate() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,
                  "scheduler":{"decision":{"type":"SINGLE"}},
                  "dispatcher":{"type":"NON_BATCH_V2","maxInflightPerPrefillWorker":4}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getDispatcher().getType()).isEqualTo(DispatcherConfig.Type.NON_BATCH_V2);
        assertThat(service.loadBalanceConfig().getDispatcher().getMaxInflightPerPrefillWorker()).isEqualTo(4);

        source.emit("""
                {"schemaVersion":3,"scheduler":{"decision":null,"scanBudgetMultiplier":2},
                  "dispatcher":{"maxInflightPerPrefillWorker":7,"fetchAttachTimeoutMs":null}}
                """);
        assertThat(service.loadBalanceConfig().getDispatcher().getType()).isEqualTo(DispatcherConfig.Type.NON_BATCH_V2);
        assertThat(service.loadBalanceConfig().getDispatcher().getMaxInflightPerPrefillWorker()).isEqualTo(7);
    }

    @Test
    void rejectsMisspelledDecodeCapAtStartupAndOnUpdate() {
        String typo = """
                {"schemaVersion":3,"dispatcher":{"maxInflightPerPrefillWorker":7},
                  "router":{"roles":{"decode":{"availability":{"maxEngineRequest":16}}}}}
                """;
        assertInvalidInitialContent(typo, "maxEngineRequest");

        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"router":{"roles":{"decode":{"availability":{"maxEngineRequests":8}}}}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        FlexlbConfig initial = service.loadBalanceConfig();
        source.emit(typo);
        assertThat(service.loadBalanceConfig()).isSameAs(initial);
    }

    @Test
    void rejectsNonBatchAtStartupAndOnUpdate() {
        assertInvalidInitialContent("""
                {"schemaVersion":0,"enableQueueing":true,"dispatcher":{"type":"NON_BATCH"}}
                """, "NON_BATCH is no longer supported");
        assertInvalidInitialContent("""
                {"schemaVersion":3,"dispatcher":{"type":"NON_BATCH"}}
                """, "NON_BATCH is no longer supported");

        FakeConfigSource source = new FakeConfigSource("Nacos", 200, "{\"schemaVersion\":3}");
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        FlexlbConfig initial = service.loadBalanceConfig();
        source.emit("""
                {"schemaVersion":3,"dispatcher":{"type":"NON_BATCH","maxInflightPerPrefillWorker":7}}
                """);
        assertThat(service.loadBalanceConfig()).isSameAs(initial);
    }

    @Test
    void rejectsScalarCoercionInSourceFields() {
        assertInvalidInitialContent(
                "{\"schemaVersion\":\"2\"}",
                "schemaVersion must be an integer");
    }

    @Test
    void mergesNestedConfigurationWithoutResettingSiblingFields() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                "{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"warn\"}}}");

        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));

        assertThat(service.loadBalanceConfig().getObservability()
                .getLogging().getLevel()).isEqualTo(LogLevel.WARN);
        assertThat(service.loadBalanceConfig().getRouter().getRoles()).isNotNull();
    }

    @Test
    void keepsModelServiceConfigIndependentFromDynamicFlexlbSources() throws Exception {
        ConfigService service = new EnvironmentVariables(Map.of("MODEL_SERVICE_CONFIG",
                "{\"discovery_file\":\"environment-workers.json\",\"role_endpoints\":[]}", "FLEXLB_CONFIG",
                "{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"error\"}}}")).execute(() -> {
                    EnvironmentConfigSource environmentSource =
                            new EnvironmentConfigSource();
                    environmentSource.initialize();
                    ConfigService.register(new FakeConfigSource(
                            "Nacos",
                            200,
                            "{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"warn\"}}}"));
                    return new ConfigService();
                });
        configService = service;

        assertThat(service.modelServiceConfig().getDiscoveryFile()).isEqualTo("environment-workers.json");
        assertThat(service.loadBalanceConfig().getObservability()
                .getLogging().getLevel()).isEqualTo(LogLevel.WARN);
    }

    @Test
    void runtimeUpdatesKeepMissingFieldsAndReplaceSnapshot() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                """
                        {
                          "schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                          "observability":{
                            "logging":{"level":"warn","stdoutEnabled":true},
                            "cacheHit":{"metricsEnabled":true}
                          }
                        }
                        """);
        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));

        FlexlbConfig initialSnapshot = service.loadBalanceConfig();
        source.emit("{\"schemaVersion\":3,\"observability\":{\"cacheHit\":{\"metricsEnabled\":false}}}");
        FlexlbConfig updatedSnapshot = service.loadBalanceConfig();

        assertThat(updatedSnapshot).isNotSameAs(initialSnapshot);
        assertThat(initialSnapshot.getObservability().getCacheHit()
                .isMetricsEnabled()).isTrue();
        assertThat(updatedSnapshot.getObservability().getCacheHit()
                .isMetricsEnabled()).isFalse();
        assertThat(updatedSnapshot.getObservability().getLogging().getLevel())
                .isEqualTo(LogLevel.WARN);
        assertThat(updatedSnapshot.getObservability().getLogging()
                .isStdoutEnabled()).isTrue();
    }

    @Test
    void runtimeUpdateChangesGlobalQueueCapacityAndRejectsInvalidThreshold() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                 "scheduler":{"type":"QUEUE","maxQueuedRequests":2}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        FlexlbConfig initial = service.loadBalanceConfig();
        assertThat(initial.queueScheduler().getMaxQueuedRequests()).isEqualTo(2);

        source.emit("{\"schemaVersion\":3,\"scheduler\":{\"maxQueuedRequests\":3}}");
        assertThat(service.loadBalanceConfig()).isNotSameAs(initial);
        assertThat(service.loadBalanceConfig().queueScheduler().getMaxQueuedRequests()).isEqualTo(3);

        source.emit("{\"schemaVersion\":3,\"scheduler\":{\"maxQueuedRequests\":0}}");
        assertThat(service.loadBalanceConfig().queueScheduler().getMaxQueuedRequests()).isEqualTo(3);
    }

    @Test
    void runtimeUpdatesEnableAndDisableClientFallbackWithoutChangingExistingSnapshots() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, "{\"schemaVersion\":3}");
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        FlexlbConfig initial = service.loadBalanceConfig();
        assertThat(initial.isEnableFallback()).isFalse();

        source.emit("{\"schemaVersion\":3,\"enableFallback\":true}");
        FlexlbConfig enabled = service.loadBalanceConfig();
        assertThat(enabled.isEnableFallback()).isTrue();
        assertThat(initial.isEnableFallback()).isFalse();

        source.emit("{\"schemaVersion\":3,\"enableFallback\":false}");
        assertThat(service.loadBalanceConfig().isEnableFallback()).isFalse();
        assertThat(enabled.isEnableFallback()).isTrue();
    }

    @Test
    void runtimeUpdatesEnableAndDisablePrefillWorkloadUpdate() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, "{\"schemaVersion\":3}");
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        var initial = service.loadBalanceConfig().getRouter().getRoles().getPrefill();
        assertThat(initial.isEnableWorkloadUpdate()).isFalse();

        String update = "{\"schemaVersion\":3,\"router\":{\"roles\":{\"prefill\":{\"enableWorkloadUpdate\":%s}}}}";
        source.emit(update.formatted(true));
        var enabled = service.loadBalanceConfig().getRouter().getRoles().getPrefill();
        assertThat(enabled.isEnableWorkloadUpdate()).isTrue();
        assertThat(initial.isEnableWorkloadUpdate()).isFalse();

        source.emit(update.formatted(false));
        assertThat(service.loadBalanceConfig().getRouter().getRoles().getPrefill().isEnableWorkloadUpdate()).isFalse();
        assertThat(enabled.isEnableWorkloadUpdate()).isTrue();
    }

    @Test
    void runtimeUpdateReplacesDecodeLimitsWithoutChangingExistingSnapshot() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                 "router":{"roles":{"decode":{"availability":{"maxEngineRequests":128,"maxKvUsagePercent":90}}}}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        FlexlbConfig initial = service.loadBalanceConfig();

        source.emit("""
                {"schemaVersion":3,"router":{"roles":{"decode":{"availability":{
                    "maxEngineRequests":256,"maxKvUsagePercent":95}}}}}
                """);
        FlexlbConfig updated = service.loadBalanceConfig();
        assertThat(updated).isNotSameAs(initial);
        assertThat(initial.getRouter().getRoles().getDecode().getAvailability().getMaxEngineRequests()).isEqualTo(128L);
        assertThat(updated.getRouter().getRoles().getDecode().getAvailability().getMaxEngineRequests()).isEqualTo(256L);
        assertThat(initial.getRouter().getRoles().getDecode().getAvailability().getMaxKvUsagePercent()).isEqualTo(90);
        assertThat(updated.getRouter().getRoles().getDecode().getAvailability().getMaxKvUsagePercent()).isEqualTo(95);

        source.emit("{\"schemaVersion\":3,\"router\":{\"roles\":{\"decode\":{\"availability\":{\"maxKvUsagePercent\":0}}}}}");
        assertThat(service.loadBalanceConfig()).isSameAs(updated);
    }

    @Test
    void nacosUpdatesStatusPollFailureThresholdAndKeepsLastValidConfig() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, "{\"schemaVersion\":3}");
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getWorkerRegistry().getHealth().getStatusPollFailureThreshold())
                .isEqualTo(10);

        String update = """
                {"schemaVersion":3,"workerRegistry":{"health":{"statusPollFailureThreshold":%s}}}
                """;
        source.emit(update.formatted(4));
        FlexlbConfig updated = service.loadBalanceConfig();
        assertThat(updated.getWorkerRegistry().getHealth().getStatusPollFailureThreshold()).isEqualTo(4);

        for (String invalid : List.of("0", "-1", "2.5", "\"4\"", "null")) {
            source.emit(update.formatted(invalid));
            assertThat(service.loadBalanceConfig()).isSameAs(updated);
        }
    }

    @Test
    void runtimeUpdateChangesHighPriorityThreshold() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                 "scheduler":{"ordering":{"type":"PRIORITY","highPriorityThreshold":50}}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().priorityOrdering().getHighPriorityThreshold()).isEqualTo(50);

        source.emit("{\"schemaVersion\":3,\"scheduler\":{\"ordering\":{\"highPriorityThreshold\":70}}}");
        assertThat(service.loadBalanceConfig().priorityOrdering().getHighPriorityThreshold()).isEqualTo(70);
    }

    @Test
    void runtimeUpdatesPrefillCacheWorkWeightsAndKeepsTheLastValidSnapshot() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, "{\"schemaVersion\":3}");
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        var initial = service.loadBalanceConfig().getRouter().getRoles().getPrefill().getExecutionTimeEstimator();
        source.emit("""
                {"schemaVersion":3,"router":{"roles":{"prefill":{"executionTimeEstimator":{
                    "localWeight":0.5,"remoteWeight":0.2}}}}}
                """);
        var updated = service.loadBalanceConfig().getRouter().getRoles().getPrefill().getExecutionTimeEstimator();
        assertThat(initial.getLocalWeight()).isEqualTo(1.0);
        assertThat(initial.getRemoteWeight()).isEqualTo(1.0);
        assertThat(updated.getLocalWeight()).isEqualTo(0.5);
        assertThat(updated.getRemoteWeight()).isEqualTo(0.2);
        source.emit("""
                {"schemaVersion":3,"router":{"roles":{"prefill":{"executionTimeEstimator":{"remoteWeight":0}}}}}
                """);
        FlexlbConfig latest = service.loadBalanceConfig();
        var estimator = latest.getRouter().getRoles().getPrefill().getExecutionTimeEstimator();
        assertThat(estimator.getLocalWeight()).isEqualTo(0.5);
        assertThat(estimator.getRemoteWeight()).isEqualTo(0.0);
        source.emit("""
                {"schemaVersion":3,"router":{"roles":{"prefill":{"executionTimeEstimator":{"localWeight":-1}}}}}
                """);
        assertThat(service.loadBalanceConfig()).isSameAs(latest);
    }

    @Test
    void runtimeUpdateLogsTheNewSourceSchemaVersion() {
        ch.qos.logback.classic.Logger logger =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(ConfigService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            FakeConfigSource source = new FakeConfigSource("Nacos", 200, "{\"schemaVersion\":0,\"enableQueueing\":true}");
            createService(List.of(environmentSource(Map.of()), source));
            assertThat(appender.list)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .anyMatch(message -> message.startsWith("FlexLB config loaded: schemaVersion=0,"));

            appender.list.clear();
            source.emit("{\"schemaVersion\":3,\"scheduler\":{\"type\":\"QUEUE\"},\"dispatcher\":{\"type\":\"NON_BATCH_V2\"}}");

            assertThat(appender.list)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .anyMatch(message -> message.startsWith("FlexLB config loaded: schemaVersion=3,"));
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    void acceptsKvcmQueryPoolSizeFromNacosUpdates() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getKvcmAndStandbyConfig().getQueryChannelsPerLeader()).isEqualTo(8);

        source.emit("""
                {"schemaVersion":3,"cacheMatching":{"queryChannelsPerLeader":12}}
                """);
        FlexlbConfig updated = service.loadBalanceConfig();
        assertThat(updated.getKvcmAndStandbyConfig().getQueryChannelsPerLeader()).isEqualTo(12);

        source.emit("""
                {"schemaVersion":3,"cacheMatching":{"queryChannelsPerLeader":0}}
                """);
        assertThat(service.loadBalanceConfig()).isSameAs(updated);
    }

    @Test
    void taggedUnionTypeChangesReplaceTheWholeBranch() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                """
                        {
                          "schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                          "cacheMatching": {
                            "type": "KVCM",
                            "requestTimeoutMs": 900,
                            "leaderRefreshIntervalMs": 20000
                          }
                        }
                        """);
        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));

        source.emit("{\"schemaVersion\":3,\"cacheMatching\":{\"requestTimeoutMs\":750}}");
        KvcmCacheMatchingConfig patched = (KvcmCacheMatchingConfig)
                service.loadBalanceConfig().getCacheMatching();
        assertThat(patched.getRequestTimeoutMs()).isEqualTo(750);
        assertThat(patched.getLeaderRefreshIntervalMs()).isEqualTo(20_000);

        source.emit("{\"schemaVersion\":3,\"cacheMatching\":{\"type\":\"LOCAL_SYNC\"}}");
        assertThat(service.loadBalanceConfig().getCacheMatching())
                .isInstanceOf(LocalSyncCacheMatchingConfig.class);

        source.emit("{\"schemaVersion\":3,\"cacheMatching\":{\"type\":\"KVCM\"}}");
        KvcmCacheMatchingConfig replaced = (KvcmCacheMatchingConfig)
                service.loadBalanceConfig().getCacheMatching();
        assertThat(replaced.getRequestTimeoutMs())
                .isEqualTo(KvcmCacheMatchingConfig.DEFAULT_REQUEST_TIMEOUT_MS);
        assertThat(replaced.getLeaderRefreshIntervalMs())
                .isEqualTo(KvcmCacheMatchingConfig.DEFAULT_LEADER_REFRESH_INTERVAL_MS);
    }

    @Test
    void ordinaryTypeChangesKeepConfiguredSiblingFields() {
        FlexlbConfig base = FlexlbConfigMerger.mergeWithDefaults("""
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                 "dispatcher":{"type":"NON_BATCH_V2","maxInflightPerPrefillWorker":7,"prefillSubqueueLimitMultiplier":5}}
                """);

        FlexlbConfig merged = FlexlbConfigMerger.merge(base,
                "{\"dispatcher\":{\"type\":\"NON_BATCH_V2\"}}", "test");

        assertThat(merged.getDispatcher().typeName()).isEqualTo("NON_BATCH_V2");
        assertThat(merged.getDispatcher().getMaxInflightPerPrefillWorker()).isEqualTo(7);
        assertThat(merged.getDispatcher().getPrefillSubqueueLimitMultiplier()).isEqualTo(5);
    }

    @Test
    void laterInitialSourceCanReplacePriorityOrderingWithFifo() {
        EnvironmentConfigSource environment = environmentSource(Map.of("FLEXLB_CONFIG", """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                 "scheduler":{"queueTimeoutMs":5000,"ordering":{"type":"PRIORITY","defaultPriority":70}},
                 "dispatcher":{"maxInflightPerPrefillWorker":7}}
                """));
        FakeConfigSource nacos = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"scheduler":{"ordering":{"type":"FIFO"}}}
                """);

        ConfigService service = createService(List.of(environment, nacos));

        assertThat(service.loadBalanceConfig().getScheduler().getOrdering().getType())
                .isEqualTo(QueueOrderingConfig.Type.FIFO);
        assertThat(service.loadBalanceConfig().getScheduler().getOrdering().getPreemption()).isNull();
        assertThat(service.loadBalanceConfig().getScheduler().getQueueTimeoutMs()).isEqualTo(5000);
        assertThat(service.loadBalanceConfig().getDispatcher().getMaxInflightPerPrefillWorker()).isEqualTo(7);
    }

    @Test
    void runtimeUpdateKeepsStartupDecodeQueueThreadsWhileUpdatingOtherFields() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"dispatcher":{"type":"NON_BATCH_V2","decodeQueueThreads":4}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getDispatcher().getDecodeQueueThreads()).isEqualTo(4);

        source.emit("""
                {"schemaVersion":3,"dispatcher":{"decodeQueueThreads":2,"maxInflightPerPrefillWorker":9}}
                """);
        assertThat(service.loadBalanceConfig().getDispatcher().getDecodeQueueThreads()).isEqualTo(4);
        assertThat(service.loadBalanceConfig().getDispatcher().getMaxInflightPerPrefillWorker()).isEqualTo(9);
        FlexlbConfig previous = service.loadBalanceConfig();
        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"decodeQueueThreads\":0}}");
        assertThat(service.loadBalanceConfig()).isSameAs(previous);
    }

    @Test
    void runtimeUpdateKeepsStartupMainQueueConsumerThreadsWhileUpdatingOtherFields() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"dispatcher":{"type":"NON_BATCH_V2","mainQueueConsumerThreads":1}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));

        source.emit("""
                {"schemaVersion":3,"dispatcher":{"mainQueueConsumerThreads":24,"maxInflightPerPrefillWorker":9}}
                """);

        FlexlbConfig previous = service.loadBalanceConfig();
        assertThat(previous.getDispatcher().getMainQueueConsumerThreads()).isEqualTo(1);
        assertThat(previous.getDispatcher().getMaxInflightPerPrefillWorker()).isEqualTo(9);
        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"mainQueueConsumerThreads\":0}}");
        assertThat(service.loadBalanceConfig()).isSameAs(previous);
    }

    @Test
    void runtimeUpdateStoresNewRequestPreparePoolSizesInConfigSnapshot() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"dispatcher":{"type":"NON_BATCH_V2","requestPrepareThreads":8,
                  "requestPrepareMaxThreads":16}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getDispatcher().getRequestPrepareThreads()).isEqualTo(8);
        assertThat(service.loadBalanceConfig().getDispatcher().getRequestPrepareMaxThreads()).isEqualTo(16);

        source.emit("""
                {"schemaVersion":3,"dispatcher":{"requestPrepareThreads":3,"requestPrepareMaxThreads":6,
                  "maxInflightPerPrefillWorker":9}}
                """);
        FlexlbConfig updated = service.loadBalanceConfig();
        assertThat(updated.getDispatcher().getRequestPrepareThreads()).isEqualTo(3);
        assertThat(updated.getDispatcher().getRequestPrepareMaxThreads()).isEqualTo(6);
        assertThat(updated.getDispatcher().getMaxInflightPerPrefillWorker()).isEqualTo(9);

        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"requestPrepareMaxThreads\":2}}");
        assertThat(service.loadBalanceConfig()).isSameAs(updated);
    }

    @Test
    void runtimeUpdateChangesDispatchStarvationThreshold() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                 "dispatcher":{"type":"NON_BATCH_V2"}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getDispatcher().getDispatchStarvationThresholdMs()).isEqualTo(500L);

        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"dispatchStarvationThresholdMs\":2000}}");

        assertThat(service.loadBalanceConfig().getDispatcher().getDispatchStarvationThresholdMs()).isEqualTo(2000L);
    }

    @Test
    void runtimeUpdateChangesCacheMatchResultTtl() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                 "dispatcher":{"type":"NON_BATCH_V2"}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getDispatcher().getCacheMatchResultTtlMs()).isEqualTo(30_000L);
        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"cacheMatchResultTtlMs\":5000}}");
        assertThat(service.loadBalanceConfig().getDispatcher().getCacheMatchResultTtlMs()).isEqualTo(5000L);
    }

    @Test
    void runtimeUpdateChangesSharedSlotRetryAndRejectsZero() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getDispatcher().getSharedSlotRetryMs()).isEqualTo(5L);

        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"sharedSlotRetryMs\":20}}");
        FlexlbConfig updated = service.loadBalanceConfig();
        assertThat(updated.getDispatcher().getSharedSlotRetryMs()).isEqualTo(20L);

        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"sharedSlotRetryMs\":0}}");
        assertThat(service.loadBalanceConfig()).isSameAs(updated);
    }

    @Test
    void runtimeUpdateChangesMaxPrepareWindowAndRejectsZero() {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, """
                {"schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}}}
                """);
        ConfigService service = createService(List.of(environmentSource(Map.of()), source));
        assertThat(service.loadBalanceConfig().getDispatcher().getMaxPrepareWindow()).isEqualTo(128);

        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"maxPrepareWindow\":32}}");
        FlexlbConfig updated = service.loadBalanceConfig();
        assertThat(updated.getDispatcher().getMaxPrepareWindow()).isEqualTo(32);

        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"maxPrepareWindow\":0}}");
        assertThat(service.loadBalanceConfig()).isSameAs(updated);
    }

    @Test
    void arraysReplaceAsAWholeAndJsonNullIsRejected() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                """
                        {
                          "schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                          "scheduler": {
                            "type": "QUEUE",
                            "ordering": {
                              "type": "PRIORITY",
                              "preemption": {
                                "allowedVictimStages": [
                                  "PREFILL_QUEUED",
                                  "DECODE_RESERVED"
                                ]
                              }
                            }
                          },
                          "dispatcher": {"type": "NON_BATCH_V2"}
                        }
                        """);
        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));

        source.emit("""
                {
                  "schemaVersion":3,"requestLifecycle":{"request":{"timeoutMs":60000}},
                  "scheduler": {
                    "ordering": {
                      "preemption": {
                        "allowedVictimStages": ["PREFILL_QUEUED"]
                      }
                    }
                  }
                }
                """);
        assertThat(service.loadBalanceConfig().priorityOrdering()
                .getPreemption().getAllowedVictimStages())
                .containsExactly(VictimStage.PREFILL_QUEUED);

        FlexlbConfig lastKnownGood = service.loadBalanceConfig();
        source.emit("{\"schemaVersion\":3,\"router\":null}");
        assertThat(service.loadBalanceConfig()).isSameAs(lastKnownGood);
    }

    @Test
    void notifiesListenerWithCurrentAndRuntimeConfigurations() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                "{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"warn\"}}}");
        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));
        List<LogLevel> updates = new ArrayList<>();

        service.addUpdateListener(config -> updates.add(
                config.getObservability().getLogging().getLevel()));
        source.emit("{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"error\"}}}");

        assertThat(updates).containsExactly(LogLevel.WARN, LogLevel.ERROR);
    }

    @Test
    void rejectsBlankAndInvalidRuntimeUpdates() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                "{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"warn\"}}}");
        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));
        FlexlbConfig lastKnownGood = service.loadBalanceConfig();

        source.emit("");
        assertThat(service.loadBalanceConfig()).isSameAs(lastKnownGood);
        source.emit("{\"schemaVersion\":3,\"dispatcher\":{\"maxInflightPerPrefillWorker\":null}}");
        assertThat(service.loadBalanceConfig()).isSameAs(lastKnownGood);
    }

    @Test
    void doesNotNotifyListenersForBlankRuntimeUpdates() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                "{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"warn\"}}}");
        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));
        List<LogLevel> updates = new ArrayList<>();
        service.addUpdateListener(config -> updates.add(
                config.getObservability().getLogging().getLevel()));

        source.emit("");

        assertThat(updates).containsExactly(LogLevel.WARN);
    }

    @Test
    void closesRegisteredConfigSources() {
        FakeConfigSource source = new FakeConfigSource(
                "Nacos",
                200,
                "{\"schemaVersion\":3,\"observability\":{\"logging\":{\"level\":\"warn\"}}}");
        ConfigService service = createService(List.of(
                environmentSource(Map.of()),
                source));

        service.close();

        assertThat(source.closed).isTrue();
    }

    private ConfigService createService(List<ConfigSource> sources) {
        for (ConfigSource source : sources) {
            if (!(source instanceof EnvironmentConfigSource)) {
                ConfigService.register(source);
            }
        }
        configService = new ConfigService(List.of(new StandardConfigDocumentParser(), new V0ConfigDocumentParser()));
        return configService;
    }

    private EnvironmentConfigSource environmentSource(Map<String, String> environment) {
        try {
            return new EnvironmentVariables(environment).execute(() -> {
                EnvironmentConfigSource source = new EnvironmentConfigSource();
                source.initialize();
                return source;
            });
        } catch (Exception error) {
            throw new IllegalStateException(error);
        }
    }

    private void assertInvalidInitialContent(String content, String expectedMessage) {
        FakeConfigSource source = new FakeConfigSource("Nacos", 200, content);

        assertThatThrownBy(() -> createService(List.of(
                environmentSource(Map.of()),
                source)))
                .isInstanceOf(IllegalStateException.class)
                .hasStackTraceContaining(expectedMessage);
        assertThat(source.closed).isTrue();
    }

    private static final class FakeConfigSource implements ConfigSource {
        private final String name;
        private final int priority;
        private final String initialContent;
        private final Exception loadException;
        private Consumer<String> listener;
        private boolean loaded;
        private boolean closed;

        private FakeConfigSource(String name, int priority, String initialContent) {
            this(name, priority, initialContent, null);
        }

        private FakeConfigSource(String name, int priority, Exception loadException) {
            this(name, priority, null, loadException);
        }

        private FakeConfigSource(
                String name,
                int priority,
                String initialContent,
                Exception loadException) {
            this.name = name;
            this.priority = priority;
            this.initialContent = initialContent;
            this.loadException = loadException;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public int priority() {
            return priority;
        }

        @Override
        public void setUpdateListener(Consumer<String> listener) {
            this.listener = listener;
        }

        @Override
        public String load() throws Exception {
            loaded = true;
            if (loadException != null) {
                throw loadException;
            }
            return initialContent;
        }

        @Override
        public void close() {
            closed = true;
        }

        private void emit(String content) {
            listener.accept(content);
        }
    }
}
