/*
 * Copyright 1999-2018 Alibaba Group Holding Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.alibaba.nacos.config.server.service;

import com.alibaba.nacos.common.utils.MD5Utils;
import com.alibaba.nacos.config.server.model.ConfigInfoBetaWrapper;
import com.alibaba.nacos.config.server.model.ConfigInfoTagWrapper;
import com.alibaba.nacos.config.server.model.ConfigInfoWrapper;
import com.alibaba.nacos.config.server.service.repository.ConfigInfoBetaPersistService;
import com.alibaba.nacos.config.server.service.repository.ConfigInfoPersistService;
import com.alibaba.nacos.config.server.service.repository.ConfigInfoTagPersistService;
import com.alibaba.nacos.config.server.utils.GroupKey2;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.alibaba.nacos.config.server.constant.Constants.ENCODE_UTF8;
import static org.mockito.ArgumentMatchers.eq;

public class ConfigDbFallbackServiceTest {

    private ConfigDbFallbackService configDbFallbackService;

    @Mock
    private ConfigInfoPersistService configInfoPersistService;

    @Mock
    private ConfigInfoBetaPersistService configInfoBetaPersistService;

    @Mock
    private ConfigInfoTagPersistService configInfoTagPersistService;

    @Before
    public void setUp() {
        MockitoAnnotations.openMocks(this);
        configDbFallbackService = new ConfigDbFallbackService(configInfoPersistService, configInfoBetaPersistService,
                configInfoTagPersistService);
    }

    @Test
    public void testFindFormalConfigFromDb() {
        final String dataId = "dataId-formal-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String content = "formal-content";
        ConfigInfoWrapper configInfo = new ConfigInfoWrapper();
        configInfo.setContent(content);
        configInfo.setMd5("db-md5-should-not-be-used");
        configInfo.setType("yaml");
        configInfo.setLastModified(100L);
        configInfo.setEncryptedDataKey("formal-key");
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant))).thenReturn(configInfo);

        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, null,
                null, "127.0.0.1");

        Assert.assertEquals(content, dbConfig.getContent());
        Assert.assertEquals(MD5Utils.md5Hex(content, ENCODE_UTF8), dbConfig.getMd5());
        Assert.assertEquals("yaml", dbConfig.getType());
        Assert.assertEquals(100L, dbConfig.getLastModified());
        Assert.assertEquals("formal-key", dbConfig.getEncryptedDataKey());
        Assert.assertFalse(dbConfig.isBeta());
        Assert.assertNull(dbConfig.getTag());
    }

    @Test
    public void testFindAutoTagConfigFromDb() {
        final String dataId = "dataId-tag-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String tag = "gray";
        final String content = "tag-content";
        ConfigInfoTagWrapper tagConfig = new ConfigInfoTagWrapper();
        tagConfig.setContent(content);
        tagConfig.setLastModified(200L);
        Mockito.when(configInfoTagPersistService.findConfigInfo4Tag(eq(dataId), eq(group), eq(tenant), eq(tag)))
                .thenReturn(tagConfig);

        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, null,
                tag, "127.0.0.1");

        Assert.assertEquals(content, dbConfig.getContent());
        Assert.assertEquals(tag, dbConfig.getTag());
        Assert.assertEquals(MD5Utils.md5Hex(content, ENCODE_UTF8), dbConfig.getMd5());
        // 修复类型丢失后，tag 读取会再次查询正式配置并补齐 type。
        // 具体行为由 testTagFallbackBackfillsTypeFromFormal 覆盖。
        Mockito.verify(configInfoPersistService, Mockito.times(1))
                .findConfigInfo(eq(dataId), eq(group), eq(tenant));
    }

    @Test
    public void testBetaConfigHasPriority() {
        final String dataId = "dataId-beta-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String content = "beta-content";
        ConfigInfoBetaWrapper betaConfig = new ConfigInfoBetaWrapper();
        betaConfig.setContent(content);
        betaConfig.setBetaIps("127.0.0.1,127.0.0.2");
        betaConfig.setLastModified(300L);
        betaConfig.setEncryptedDataKey("beta-key");
        Mockito.when(configInfoBetaPersistService.findConfigInfo4Beta(eq(dataId), eq(group), eq(tenant)))
                .thenReturn(betaConfig);

        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, null,
                "gray", "127.0.0.1");

        Assert.assertTrue(dbConfig.isBeta());
        Assert.assertEquals(content, dbConfig.getContent());
        Assert.assertEquals("beta-key", dbConfig.getEncryptedDataKey());
        Mockito.verify(configInfoTagPersistService, Mockito.never())
                .findConfigInfo4Tag(eq(dataId), eq(group), eq(tenant), eq("gray"));
    }

    /**
     * beta 查询异常时，{@link ConfigDbFallbackService#findConfig} 不能静默回退到正式配置.
     * 查询失败和“没有 beta 记录”语义不同；误判会让 beta 客户端收到正式配置，
     * 并用错误视图覆盖本地快照。
     */
    @Test(expected = RuntimeException.class)
    public void testBetaQueryExceptionPropagates() {
        final String dataId = "dataId-beta-ex-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        Mockito.when(configInfoBetaPersistService.findConfigInfo4Beta(eq(dataId), eq(group), eq(tenant)))
                .thenThrow(new RuntimeException("beta table unavailable"));

        configDbFallbackService.findConfig(dataId, group, tenant, null, null, "127.0.0.1");
    }

    /**
     * 显式 tag 查询异常时，行为与 beta 查询异常一致，不能降级为 NOT_FOUND.
     * 调用方应返回 FAIL，避免客户端用错误的“配置不存在”结果覆盖本地快照。
     */
    @Test(expected = RuntimeException.class)
    public void testTagQueryExceptionPropagates() {
        final String dataId = "dataId-tag-ex-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        Mockito.when(configInfoBetaPersistService.findConfigInfo4Beta(eq(dataId), eq(group), eq(tenant)))
                .thenReturn(null);
        Mockito.when(configInfoTagPersistService.findConfigInfo4Tag(eq(dataId), eq(group), eq(tenant), eq("gray")))
                .thenThrow(new RuntimeException("tag table unavailable"));

        configDbFallbackService.findConfig(dataId, group, tenant, "gray", null, "127.0.0.1");
    }

    @Test
    public void testCompareMd5FallbackToDb() {
        // 这里不 mock ConfigCacheService，因此本地缓存视角等同于“未命中”。
        // compareMd5 必须继续走数据库。这里 mock findConfigInfo，而不是
        // findConfigInfoState，因为后者 SQL 不包含 md5 列；实现会读取 content
        // 并重新计算 md5，与 dump 链路保持一致。
        final String dataId = "dataId-md5-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String groupKey = GroupKey2.getKey(dataId, group, tenant);
        final String content = "md5-content";
        final String md5 = MD5Utils.md5Hex(content, ENCODE_UTF8);
        ConfigInfoWrapper formal = new ConfigInfoWrapper();
        formal.setDataId(dataId);
        formal.setGroup(group);
        formal.setTenant(tenant);
        formal.setContent(content);
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant))).thenReturn(formal);

        Map<String, String> sameMd5Map = new HashMap<>();
        sameMd5Map.put(groupKey, md5);
        List<String> noChangedGroups = configDbFallbackService.compareMd5("127.0.0.1", null, sameMd5Map);
        Assert.assertTrue(noChangedGroups.isEmpty());

        Map<String, String> differentMd5Map = new HashMap<>();
        differentMd5Map.put(groupKey, "old-md5");
        List<String> changedGroups = configDbFallbackService.compareMd5("127.0.0.1", null, differentMd5Map);
        Assert.assertEquals(1, changedGroups.size());
        Assert.assertEquals(groupKey, changedGroups.get(0));

        // findConfigInfoState 不能被调用：它的 SQL 不查询 md5，会让冷缓存下的
        // 正式配置被误判为变更。
        Mockito.verify(configInfoPersistService, Mockito.never())
                .findConfigInfoState(eq(dataId), eq(group), eq(tenant));
    }

    /**
     * 冷缓存下数据库存在正式配置时.
     *
     * <p>客户端 md5 已经等于真实内容 md5 时，
     * compareMd5 必须返回“无变更”。如果从 findConfigInfoState 读取 md5，
     * 由于底层 SQL 不查询 md5，字段会变成空值，导致所有冷缓存正式配置
     * 都被误判为变更，并形成通知和拉取循环。
     */
    @Test
    public void testColdCacheFormalReportsUnchangedWhenClientMd5Matches() {
        final String dataId = "dataId-cold-formal-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String groupKey = GroupKey2.getKey(dataId, group, tenant);
        final String content = "real-content-payload";
        final String realMd5 = MD5Utils.md5Hex(content, ENCODE_UTF8);

        ConfigInfoWrapper formal = new ConfigInfoWrapper();
        formal.setDataId(dataId);
        formal.setGroup(group);
        formal.setTenant(tenant);
        formal.setContent(content);
        // 刻意不设置 wrapper.md5，要求 resolveMd5 基于 content 重新计算。
        // 这也能覆盖未来 findConfigInfo SQL 不再返回 md5 时的行为。
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant))).thenReturn(formal);

        Map<String, String> clientView = new HashMap<>();
        clientView.put(groupKey, realMd5);
        List<String> changed = configDbFallbackService.compareMd5("127.0.0.1", null, clientView);

        Assert.assertTrue("客户端 md5 已匹配真实内容 md5，不能被标记为变更",
                changed.isEmpty());
    }

    /**
     * beta 表不包含 type 列.
     *
     * <p>findConfigInfo4Beta 返回的 wrapper 中 type 为空。
     * 数据库读取服务必须从正式配置补齐 type，确保客户端获得正确的
     * Content-Type 响应头，例如 yaml、json、properties。
     */
    @Test
    public void testBetaFallbackBackfillsTypeFromFormal() {
        final String dataId = "dataId-beta-type-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        ConfigInfoBetaWrapper beta = new ConfigInfoBetaWrapper();
        beta.setContent("beta-content");
        beta.setBetaIps("127.0.0.1");
        beta.setType(null); // 模拟真实 DAO 行为
        Mockito.when(configInfoBetaPersistService.findConfigInfo4Beta(eq(dataId), eq(group), eq(tenant)))
                .thenReturn(beta);
        ConfigInfoWrapper formal = new ConfigInfoWrapper();
        formal.setContent("formal-content");
        formal.setType("yaml");
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant))).thenReturn(formal);

        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, null,
                null, "127.0.0.1");

        Assert.assertNotNull(dbConfig);
        Assert.assertTrue(dbConfig.isBeta());
        Assert.assertEquals("beta-content", dbConfig.getContent());
        Assert.assertEquals("type 必须从正式配置补齐", "yaml", dbConfig.getType());
    }

    /** tag 回源时也需要从正式配置补齐 type，逻辑与 beta 场景一致. */
    @Test
    public void testTagFallbackBackfillsTypeFromFormal() {
        final String dataId = "dataId-tag-type-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String tag = "gray";
        ConfigInfoTagWrapper tagConfig = new ConfigInfoTagWrapper();
        tagConfig.setContent("tag-content");
        tagConfig.setType(null);
        Mockito.when(configInfoTagPersistService.findConfigInfo4Tag(eq(dataId), eq(group), eq(tenant), eq(tag)))
                .thenReturn(tagConfig);
        ConfigInfoWrapper formal = new ConfigInfoWrapper();
        formal.setContent("formal-content");
        formal.setType("properties");
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant))).thenReturn(formal);

        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, null,
                tag, "127.0.0.1");

        Assert.assertNotNull(dbConfig);
        Assert.assertEquals("tag-content", dbConfig.getContent());
        Assert.assertEquals(tag, dbConfig.getTag());
        Assert.assertEquals("type 必须从正式配置补齐", "properties", dbConfig.getType());
    }

    /**
     * 即使本地存在正式配置缓存，也必须查询数据库.
     *
     * <p>{@link ConfigDbFallbackService#isUptodate}
     * 也必须查询数据库。原因是本地没有匹配的 beta/tag 时，
     * {@link ConfigCacheService#getContentMd5} 会回退到正式配置 md5。
     * 若信任本地 md5，会在数据库已有 beta/tag 时误报“未变更”，或者在客户端
     * 拉取 beta/tag 后继续拿本地正式配置 md5 比较，形成通知和拉取循环。
     */
    @Test
    public void testIsUptodateAlwaysConsultsDatabase() {
        final String dataId = "dataId-listen-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String groupKey = GroupKey2.getKey(dataId, group, tenant);
        final String content = "real-content";
        final String realMd5 = MD5Utils.md5Hex(content, ENCODE_UTF8);

        // 写入一个旧的本地正式配置 md5，验证实现不会因本地缓存命中而短路。
        try {
            ConfigCacheService.updateMd5(groupKey, "stale-local-md5", System.currentTimeMillis(), null);

            ConfigInfoWrapper formal = new ConfigInfoWrapper();
            formal.setDataId(dataId);
            formal.setGroup(group);
            formal.setTenant(tenant);
            formal.setContent(content);
            Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant)))
                    .thenReturn(formal);

            // 客户端 md5 等于数据库真实 md5 时，即使本地旧 md5 不同，也应判定为未变更。
            Assert.assertTrue(configDbFallbackService.isUptodate(groupKey, realMd5, "127.0.0.1", null));
            // 客户端 md5 等于本地旧 md5 时，因数据库已有新 md5，应判定为变更。
            Assert.assertFalse(configDbFallbackService.isUptodate(groupKey, "stale-local-md5", "127.0.0.1", null));
            // 至少访问一次数据库，证明没有本地优先短路。
            Mockito.verify(configInfoPersistService, Mockito.atLeastOnce())
                    .findConfigInfo(eq(dataId), eq(group), eq(tenant));
        } finally {
            ConfigCacheService.remove(dataId, group, tenant);
        }
    }

    /**
     * beta 场景.
     *
     * <p>本地缓存只有正式配置，但数据库存在匹配客户端 IP 的 beta 记录。
     * 监听链路必须比较 beta md5，而不是本地正式配置 md5；否则客户端可能错过
     * beta 变更，或在“已变更”通知之间反复循环。
     */
    @Test
    public void testIsUptodateUsesDbBetaMd5WhenLocalOnlyHasFormal() {
        final String dataId = "dataId-formal+db-beta-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String groupKey = GroupKey2.getKey(dataId, group, tenant);
        final String formalContent = "formal-content";
        final String formalMd5 = MD5Utils.md5Hex(formalContent, ENCODE_UTF8);
        final String betaContent = "beta-content";
        final String betaMd5 = MD5Utils.md5Hex(betaContent, ENCODE_UTF8);

        try {
            // 本地缓存只知道正式配置；如果走 ConfigCacheService.getContentMd5，
            // 此处会返回 formalMd5，这正是需要规避的问题。
            ConfigCacheService.updateMd5(groupKey, formalMd5, System.currentTimeMillis(), null);

            ConfigInfoBetaWrapper beta = new ConfigInfoBetaWrapper();
            beta.setContent(betaContent);
            beta.setBetaIps("127.0.0.1");
            Mockito.when(configInfoBetaPersistService.findConfigInfo4Beta(eq(dataId), eq(group), eq(tenant)))
                    .thenReturn(beta);

            // 客户端已经从数据库拉取 beta 并持有 betaMd5。
            // 即使本地正式配置 md5 稳定，监听也必须与 beta md5 比较。
            Assert.assertTrue("持有 beta md5 的 beta 客户端应判定为未变更",
                    configDbFallbackService.isUptodate(groupKey, betaMd5, "127.0.0.1", null));
            // 仍持有正式配置 md5 的 beta 客户端应判定为变更。
            Assert.assertFalse("持有正式配置 md5 的 beta 客户端应判定为变更",
                    configDbFallbackService.isUptodate(groupKey, formalMd5, "127.0.0.1", null));
        } finally {
            ConfigCacheService.remove(dataId, group, tenant);
        }
    }

    /**
     * auto-tag 场景.
     *
     * <p>本地缓存只有正式配置，但数据库存在匹配 Vipserver-Tag 的 tag 记录。
     * 监听链路必须使用数据库中的 tag md5，逻辑与 beta 场景一致。
     */
    @Test
    public void testIsUptodateUsesDbTagMd5WhenLocalOnlyHasFormal() {
        final String dataId = "dataId-formal+db-tag-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String groupKey = GroupKey2.getKey(dataId, group, tenant);
        final String formalMd5 = MD5Utils.md5Hex("formal-content", ENCODE_UTF8);
        final String tagContent = "tag-content";
        final String tagMd5 = MD5Utils.md5Hex(tagContent, ENCODE_UTF8);
        final String autoTag = "gray";

        try {
            ConfigCacheService.updateMd5(groupKey, formalMd5, System.currentTimeMillis(), null);

            ConfigInfoTagWrapper tag = new ConfigInfoTagWrapper();
            tag.setContent(tagContent);
            Mockito.when(configInfoTagPersistService
                    .findConfigInfo4Tag(eq(dataId), eq(group), eq(tenant), eq(autoTag))).thenReturn(tag);

            Assert.assertTrue("持有 tag md5 的 auto-tag 客户端应判定为未变更",
                    configDbFallbackService.isUptodate(groupKey, tagMd5, "127.0.0.1", autoTag));
            Assert.assertFalse("持有正式配置 md5 的 auto-tag 客户端应判定为变更",
                    configDbFallbackService.isUptodate(groupKey, formalMd5, "127.0.0.1", autoTag));
        } finally {
            ConfigCacheService.remove(dataId, group, tenant);
        }
    }

    /**
     * 显式 tag 语义.
     *
     * <p>调用方指定 tag 且数据库不存在该 tag 时，
     * {@link ConfigDbFallbackService#findConfig} 必须返回 {@code null}，
     * 不能静默回退到正式配置。这样才能保持原 Nacos 读取语义，并让读取处理器
     * 返回带 tag 的 404。
     */
    @Test
    public void testExplicitTagDoesNotFallbackToFormal() {
        final String dataId = "dataId-explicit-tag-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        // 数据库中存在正式配置，但请求指定的 tag 不存在。
        ConfigInfoWrapper formalConfig = new ConfigInfoWrapper();
        formalConfig.setContent("formal-content");
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant)))
                .thenReturn(formalConfig);
        Mockito.when(configInfoTagPersistService.findConfigInfo4Tag(eq(dataId), eq(group), eq(tenant), eq("missing")))
                .thenReturn(null);

        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, "missing",
                null, "127.0.0.1");

        Assert.assertNull("显式 tag 不能回退到正式配置", dbConfig);
        Mockito.verify(configInfoPersistService, Mockito.never()).findConfigInfo(eq(dataId), eq(group), eq(tenant));
    }

    /**
     * beta IP 不匹配时需要跳过 beta 配置.
     *
     * <p>即使数据库存在 beta 记录，
     * {@link ConfigDbFallbackService#findConfig} 也必须跳过 beta 并返回正式配置。
     * 读取链路要求非白名单客户端感知不到 beta 内容。
     */
    @Test
    public void testBetaSkippedWhenClientIpNotInBetaIps() {
        final String dataId = "dataId-beta-skip-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        ConfigInfoBetaWrapper betaConfig = new ConfigInfoBetaWrapper();
        betaConfig.setContent("beta-content");
        betaConfig.setBetaIps("10.0.0.1,10.0.0.2");
        Mockito.when(configInfoBetaPersistService.findConfigInfo4Beta(eq(dataId), eq(group), eq(tenant)))
                .thenReturn(betaConfig);
        ConfigInfoWrapper formalConfig = new ConfigInfoWrapper();
        formalConfig.setContent("formal-content");
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant)))
                .thenReturn(formalConfig);

        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, null,
                null, "192.168.1.99");

        Assert.assertNotNull(dbConfig);
        Assert.assertFalse("不在 beta IP 白名单内的客户端只能看到正式配置", dbConfig.isBeta());
        Assert.assertEquals("formal-content", dbConfig.getContent());
    }

    /**
     * 数据库查询失败时不能返回“未变更”.
     *
     * <p>{@link ConfigDbFallbackService#isUptodate} 返回“未变更”会导致客户端停留在旧视图。
     * 否则客户端会长期停留在旧视图。这里返回 false，让客户端重新拉取配置，
     * 并在读取链路暴露真实错误。
     */
    @Test
    public void testIsUptodateReturnsFalseWhenDbErrorAndNoLocalCache() {
        final String dataId = "dataId-db-error-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String groupKey = GroupKey2.getKey(dataId, group, tenant);

        // 本地没有缓存，数据库每次查询都异常。正式配置 md5 链路应走
        // findConfigInfo，而不是 findConfigInfoState。
        Mockito.when(configInfoBetaPersistService.findConfigInfo4Beta(eq(dataId), eq(group), eq(tenant)))
                .thenThrow(new RuntimeException("beta down"));
        Mockito.when(configInfoPersistService.findConfigInfo(eq(dataId), eq(group), eq(tenant)))
                .thenThrow(new RuntimeException("formal down"));

        Assert.assertFalse(configDbFallbackService.isUptodate(groupKey, "any-client-md5", "127.0.0.1", null));
        Assert.assertFalse(configDbFallbackService.isUptodate(groupKey, "", "127.0.0.1", null));
    }

    /**
     * compareMd5 必须为每个 groupKey 查询数据库.
     *
     * <p>即使本地缓存报告 md5 已匹配，也不能跳过数据库查询。
     * 本地优先会遗漏未同步到当前节点的 beta/tag 变更，详细原因见
     * {@link #testIsUptodateAlwaysConsultsDatabase}。
     */
    @Test
    public void testCompareMd5AlwaysConsultsDatabase() {
        final String localHitDataId = "dataId-local-hit-" + System.nanoTime();
        final String localMissDataId = "dataId-local-miss-" + System.nanoTime();
        final String group = "group";
        final String tenant = "tenant";
        final String localHitGroupKey = GroupKey2.getKey(localHitDataId, group, tenant);
        final String localMissGroupKey = GroupKey2.getKey(localMissDataId, group, tenant);
        final String content = "real-content";
        final String realMd5 = MD5Utils.md5Hex(content, ENCODE_UTF8);

        try {
            // localHitGroupKey：本地 md5 等于真实 md5，看起来像“本地命中”。
            ConfigCacheService.updateMd5(localHitGroupKey, realMd5, System.currentTimeMillis(), null);
            // localMissGroupKey：本地没有缓存。

            ConfigInfoWrapper formal = new ConfigInfoWrapper();
            formal.setContent(content);
            Mockito.when(configInfoPersistService.findConfigInfo(eq(localHitDataId), eq(group), eq(tenant)))
                    .thenReturn(formal);
            Mockito.when(configInfoPersistService.findConfigInfo(eq(localMissDataId), eq(group), eq(tenant)))
                    .thenReturn(formal);

            Map<String, String> clientMd5Map = new HashMap<>();
            clientMd5Map.put(localHitGroupKey, realMd5);
            clientMd5Map.put(localMissGroupKey, realMd5);

            List<String> changed = configDbFallbackService.compareMd5("127.0.0.1", null, clientMd5Map);

            // 两个客户端都持有真实 md5，因此不应报告变更。
            Assert.assertTrue(changed.isEmpty());

            // 即使看起来“本地命中”，也必须继续查询数据库；否则会漏掉未同步到当前节点
            // 本地缓存的 beta/auto-tag 变更。
            Mockito.verify(configInfoPersistService, Mockito.times(1))
                    .findConfigInfo(eq(localHitDataId), eq(group), eq(tenant));
            Mockito.verify(configInfoPersistService, Mockito.times(1))
                    .findConfigInfo(eq(localMissDataId), eq(group), eq(tenant));
            // md5 比较不能使用 findConfigInfoState。
            Mockito.verify(configInfoPersistService, Mockito.never())
                    .findConfigInfoState(eq(localHitDataId), eq(group), eq(tenant));
            Mockito.verify(configInfoPersistService, Mockito.never())
                    .findConfigInfoState(eq(localMissDataId), eq(group), eq(tenant));
        } finally {
            ConfigCacheService.remove(localHitDataId, group, tenant);
        }
    }
}
