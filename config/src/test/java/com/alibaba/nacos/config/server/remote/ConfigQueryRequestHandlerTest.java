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

package com.alibaba.nacos.config.server.remote;

import com.alibaba.nacos.api.config.remote.request.ConfigQueryRequest;
import com.alibaba.nacos.api.config.remote.response.ConfigQueryResponse;
import com.alibaba.nacos.api.remote.request.RequestMeta;
import com.alibaba.nacos.api.remote.response.ResponseCode;
import com.alibaba.nacos.common.utils.MD5Utils;
import com.alibaba.nacos.config.server.service.ConfigDbFallbackService;
import com.alibaba.nacos.sys.env.EnvUtil;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;

import static com.alibaba.nacos.api.common.Constants.VIPSERVER_TAG;
import static com.alibaba.nacos.api.config.remote.response.ConfigQueryResponse.CONFIG_NOT_FOUND;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

/**
 * gRPC 读取链路不再访问本地缓存.
 *
 * <p>每次查询都通过 {@link ConfigDbFallbackService}
 * 读取数据库。这与监听链路的 md5 解析方式保持一致，避免出现“数据库 md5 已变更，
 * 读取结果却返回本地旧内容”的循环。
 */
@RunWith(MockitoJUnitRunner.class)
public class ConfigQueryRequestHandlerTest {

    private ConfigQueryRequestHandler configQueryRequestHandler;

    private ConfigDbFallbackService configDbFallbackService;

    private final String dataId = "dataId" + System.currentTimeMillis();

    private final String group = "group" + System.currentTimeMillis();

    private final String tenant = "tenant" + System.currentTimeMillis();

    @Before
    public void setUp() throws IOException {
        EnvUtil.setEnvironment(new StandardEnvironment());
        configQueryRequestHandler = new ConfigQueryRequestHandler();
        configDbFallbackService = Mockito.mock(ConfigDbFallbackService.class);
        ReflectionTestUtils.setField(configQueryRequestHandler, "configDbFallbackService", configDbFallbackService);
    }

    @After
    public void after() {
        EnvUtil.setEnvironment(null);
    }

    private ConfigQueryRequest buildRequest(String dataId, String group, String tenant, String tag, String autoTag) {
        ConfigQueryRequest req = new ConfigQueryRequest();
        req.setDataId(dataId);
        req.setGroup(group);
        if (tenant != null) {
            req.setTenant(tenant);
        }
        if (tag != null) {
            req.setTag(tag);
        }
        if (autoTag != null) {
            req.putHeader(VIPSERVER_TAG, autoTag);
        }
        return req;
    }

    private RequestMeta meta(String clientIp) {
        RequestMeta m = new RequestMeta();
        m.setClientIp(clientIp);
        return m;
    }

    @Test
    public void testGetFormalFromDb() throws Exception {
        String content = "formal-payload-" + System.currentTimeMillis();
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(content);
        db.setMd5(MD5Utils.md5Hex(content, "UTF-8"));
        db.setType("yaml");
        db.setEncryptedDataKey("formal-key");
        db.setLastModified(System.currentTimeMillis());
        Mockito.when(configDbFallbackService.findConfig(eq(dataId), eq(group), Mockito.any(), Mockito.any(),
                Mockito.any(), anyString())).thenReturn(db);

        ConfigQueryResponse resp = configQueryRequestHandler.handle(buildRequest(dataId, group, null, null, null),
                meta("127.0.0.1"));

        Assert.assertEquals(ResponseCode.SUCCESS.getCode(), resp.getResultCode());
        Assert.assertEquals(content, resp.getContent());
        Assert.assertEquals(db.getMd5(), resp.getMd5());
        Assert.assertEquals("yaml", resp.getContentType());
        Assert.assertEquals("formal-key", resp.getEncryptedDataKey());
        Assert.assertFalse(resp.isBeta());
        Assert.assertNull(resp.getTag());
    }

    @Test
    public void testGetBetaFromDb() throws Exception {
        String content = "beta-payload";
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(content);
        db.setMd5(MD5Utils.md5Hex(content, "UTF-8"));
        db.setBeta(true);
        db.setLastModified(System.currentTimeMillis());
        Mockito.when(configDbFallbackService.findConfig(eq(dataId), eq(group), Mockito.any(), Mockito.any(),
                Mockito.any(), eq("127.0.0.1"))).thenReturn(db);

        ConfigQueryResponse resp = configQueryRequestHandler.handle(buildRequest(dataId, group, null, null, null),
                meta("127.0.0.1"));

        Assert.assertEquals(content, resp.getContent());
        Assert.assertTrue(resp.isBeta());
    }

    @Test
    public void testGetExplicitTagFromDb() throws Exception {
        String specificTag = "specific_tag";
        String content = "tag-payload";
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(content);
        db.setMd5(MD5Utils.md5Hex(content, "UTF-8"));
        db.setTag(specificTag);
        db.setLastModified(System.currentTimeMillis());
        Mockito.when(configDbFallbackService.findConfig(eq(dataId), eq(group), Mockito.any(), eq(specificTag),
                Mockito.any(), anyString())).thenReturn(db);

        ConfigQueryResponse resp = configQueryRequestHandler.handle(
                buildRequest(dataId, group, null, specificTag, null), meta("127.0.0.1"));

        Assert.assertEquals(content, resp.getContent());
        Assert.assertEquals(specificTag, resp.getTag());
    }

    @Test
    public void testGetExplicitTagNotFoundReturns404WithTagPreserved() throws Exception {
        String specificTag = "specific_tag";
        String autoTag = "auto_tag111";
        Mockito.when(configDbFallbackService.findConfig(eq(dataId), eq(group), Mockito.any(), eq(specificTag),
                eq(autoTag), anyString())).thenReturn(null);

        ConfigQueryResponse resp = configQueryRequestHandler.handle(
                buildRequest(dataId, group, null, specificTag, autoTag), meta("127.0.0.1"));

        Assert.assertNull(resp.getContent());
        Assert.assertEquals(CONFIG_NOT_FOUND, resp.getErrorCode());
        Assert.assertEquals("explicit tag must remain on the NOT_FOUND response", specificTag, resp.getTag());
    }

    @Test
    public void testGetAutoTagFromDb() throws Exception {
        String autoTag = "gray";
        String content = "auto-tag-payload";
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(content);
        db.setMd5(MD5Utils.md5Hex(content, "UTF-8"));
        db.setTag(autoTag);
        db.setLastModified(System.currentTimeMillis());
        Mockito.when(configDbFallbackService.findConfig(eq(dataId), eq(group), Mockito.any(), Mockito.any(),
                eq(autoTag), anyString())).thenReturn(db);

        ConfigQueryResponse resp = configQueryRequestHandler.handle(buildRequest(dataId, group, null, null, autoTag),
                meta("127.0.0.1"));

        Assert.assertEquals(content, resp.getContent());
        Assert.assertEquals(autoTag, resp.getTag());
    }

    @Test
    public void testGetConfigNotExist() throws Exception {
        Mockito.when(configDbFallbackService.findConfig(any(), any(), any(), any(), any(), any())).thenReturn(null);

        ConfigQueryResponse resp = configQueryRequestHandler.handle(buildRequest(dataId, group, tenant, null, null),
                meta("127.0.0.1"));

        Assert.assertEquals(CONFIG_NOT_FOUND, resp.getErrorCode());
        Assert.assertNull(resp.getContent());
        Assert.assertNull(resp.getMd5());
        Assert.assertFalse(resp.isBeta());
        Assert.assertNull(resp.getTag());
    }

    /**
     * 数据库查询异常时，处理器必须返回 FAIL，不能静默降级为 NOT_FOUND.
     * 否则客户端可能用错误的“配置不存在”结果覆盖本地快照。
     */
    @Test
    public void testDbExceptionPropagatesAsFail() throws Exception {
        Mockito.when(configDbFallbackService.findConfig(any(), any(), any(), any(), any(), any()))
                .thenThrow(new RuntimeException("db down"));

        ConfigQueryResponse resp = configQueryRequestHandler.handle(buildRequest(dataId, group, tenant, null, null),
                meta("127.0.0.1"));

        Assert.assertEquals(ResponseCode.FAIL.getCode(), resp.getResultCode());
        Assert.assertNotEquals("数据库异常不能返回 config not found", CONFIG_NOT_FOUND,
                resp.getErrorCode());
    }

    /**
     * 读取链路必须始终走数据库.
     * 这样才能与监听链路的 md5 视图保持一致。
     *
     * <p>这里刻意不构造本地缓存，因为新实现的读取链路根本不会访问
     * ConfigCacheService；测试关注的是处理器是否委托数据库查询服务。
     */
    @Test
    public void testReadAlwaysGoesThroughDbFallback() throws Exception {
        Mockito.when(configDbFallbackService.findConfig(any(), any(), any(), any(), any(), any())).thenReturn(null);

        configQueryRequestHandler.handle(buildRequest(dataId, group, tenant, null, null), meta("127.0.0.1"));

        Mockito.verify(configDbFallbackService, Mockito.times(1)).findConfig(any(), any(), any(), any(), any(), any());
    }
}
