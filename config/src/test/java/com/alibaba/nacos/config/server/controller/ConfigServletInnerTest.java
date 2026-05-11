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

package com.alibaba.nacos.config.server.controller;

import com.alibaba.nacos.api.model.v2.Result;
import com.alibaba.nacos.common.constant.HttpHeaderConsts;
import com.alibaba.nacos.common.http.param.MediaType;
import com.alibaba.nacos.common.utils.JacksonUtils;
import com.alibaba.nacos.common.utils.MD5Utils;
import com.alibaba.nacos.config.server.constant.Constants;
import com.alibaba.nacos.config.server.service.ConfigDbFallbackService;
import com.alibaba.nacos.config.server.service.LongPollingService;
import com.alibaba.nacos.config.server.utils.MD5Util;
import com.alibaba.nacos.config.server.utils.PropertyUtil;
import com.alibaba.nacos.sys.env.EnvUtil;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;
import org.springframework.test.context.web.WebAppConfiguration;
import org.springframework.test.util.ReflectionTestUtils;

import javax.servlet.http.HttpServletResponse;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.alibaba.nacos.api.common.Constants.VIPSERVER_TAG;
import static com.alibaba.nacos.config.server.constant.Constants.CONTENT_MD5;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

/**
 * HTTP 读取链路不再访问本地缓存.
 * {@link ConfigServletInner#doGetConfig(javax.servlet.http.HttpServletRequest,
 * javax.servlet.http.HttpServletResponse, String, String, String, String,
 * String, String, boolean)} 直接委托 {@link ConfigDbFallbackService} 查询数据库。
 * 这些测试统一通过该 mock 驱动读取行为，确保 HTTP 与 gRPC 读取链路保持一致。
 */
@RunWith(SpringJUnit4ClassRunner.class)
@WebAppConfiguration
public class ConfigServletInnerTest {

    @InjectMocks
    ConfigServletInner configServletInner;

    @Mock
    private LongPollingService longPollingService;

    @Mock
    private ConfigDbFallbackService configDbFallbackService;

    MockedStatic<PropertyUtil> propertyUtilMockedStatic;

    MockedStatic<MD5Util> md5UtilMockedStatic;

    @Before
    public void setUp() {
        EnvUtil.setEnvironment(new StandardEnvironment());
        ReflectionTestUtils.setField(configServletInner, "longPollingService", longPollingService);
        ReflectionTestUtils.setField(configServletInner, "configDbFallbackService", configDbFallbackService);
        propertyUtilMockedStatic = Mockito.mockStatic(PropertyUtil.class);
        propertyUtilMockedStatic.when(PropertyUtil::getMaxContent).thenReturn(1024 * 1000);
        md5UtilMockedStatic = Mockito.mockStatic(MD5Util.class);
    }

    @After
    public void after() {
        if (propertyUtilMockedStatic != null) {
            propertyUtilMockedStatic.close();
        }
        if (md5UtilMockedStatic != null) {
            md5UtilMockedStatic.close();
        }
    }

    @Test
    public void testDoPollingConfig() throws Exception {
        Map<String, String> clientMd5Map = new HashMap<>();
        List<String> changedGroups = new ArrayList<>();
        changedGroups.add("1");
        changedGroups.add("2");

        when(configDbFallbackService.compareMd5(anyString(), Mockito.isNull(), Mockito.eq(clientMd5Map)))
                .thenReturn(changedGroups);
        md5UtilMockedStatic.when(() -> MD5Util.compareMd5OldResult(changedGroups)).thenReturn("test-old");
        md5UtilMockedStatic.when(() -> MD5Util.compareMd5ResultString(changedGroups)).thenReturn("test-new");

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        String actualValue = configServletInner.doPollingConfig(request, response, clientMd5Map, 1);

        Assert.assertEquals(HttpServletResponse.SC_OK + "", actualValue);
        Assert.assertEquals("test-old", response.getHeader(Constants.PROBE_MODIFY_RESPONSE));
        Assert.assertEquals("test-new", response.getHeader(Constants.PROBE_MODIFY_RESPONSE_NEW));
        Assert.assertEquals("no-cache,no-store", response.getHeader("Cache-Control"));
    }

    @Test
    public void testDoGetConfigFormalFromDb() throws Exception {
        String content = "content345678";
        String md5 = MD5Utils.md5Hex(content, "UTF-8");
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(content);
        db.setMd5(md5);
        db.setEncryptedDataKey("key2345678");
        db.setLastModified(System.currentTimeMillis());
        db.setPullEvent("pull");

        String dataId = "dataId-formal";
        String group = "group";
        String tenant = "tenant";
        when(configDbFallbackService.findConfig(eq(dataId), eq(group), eq(tenant), isNull(), isNull(), anyString()))
                .thenReturn(db);

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        String actualValue = configServletInner.doGetConfig(request, response, dataId, group, tenant, null, "true",
                "localhost");

        Assert.assertEquals(HttpServletResponse.SC_OK + "", actualValue);
        Assert.assertEquals(content, response.getContentAsString());
        Assert.assertEquals(md5, response.getHeader(CONTENT_MD5));
        Assert.assertEquals("key2345678", response.getHeader("Encrypted-Data-Key"));
    }

    @Test
    public void testDoGetConfigFormalV2FromDb() throws Exception {
        String content = "content345678";
        String md5 = MD5Utils.md5Hex(content, "UTF-8");
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(content);
        db.setMd5(md5);
        db.setEncryptedDataKey("key2345678");
        db.setLastModified(System.currentTimeMillis());
        db.setPullEvent("pull");

        String dataId = "dataId-formal-v2";
        String group = "group";
        String tenant = "tenant";
        when(configDbFallbackService.findConfig(eq(dataId), eq(group), eq(tenant), isNull(), isNull(), anyString()))
                .thenReturn(db);

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        String actualValue = configServletInner.doGetConfig(request, response, dataId, group, tenant, null, "true",
                "localhost", true);

        Assert.assertEquals(HttpServletResponse.SC_OK + "", actualValue);
        Assert.assertEquals(JacksonUtils.toJson(Result.success(content)), response.getContentAsString());
        Assert.assertEquals(md5, response.getHeader(CONTENT_MD5));
        Assert.assertEquals("key2345678", response.getHeader("Encrypted-Data-Key"));
        Assert.assertEquals(MediaType.APPLICATION_JSON, response.getHeader(HttpHeaderConsts.CONTENT_TYPE));
    }

    @Test
    public void testDoGetConfigBetaFromDb() throws Exception {
        String betaContent = "beta-content";
        String betaMd5 = MD5Utils.md5Hex(betaContent, "UTF-8");
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(betaContent);
        db.setMd5(betaMd5);
        db.setBeta(true);
        db.setEncryptedDataKey("betaKey1234567");
        db.setLastModified(System.currentTimeMillis());
        db.setPullEvent("pull-beta");

        String dataId = "dataId-beta";
        String group = "group";
        String tenant = "tenant";
        when(configDbFallbackService.findConfig(eq(dataId), eq(group), eq(tenant), Mockito.any(), Mockito.any(),
                anyString())).thenReturn(db);

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        String actualValue = configServletInner.doGetConfig(request, response, dataId, group, tenant, "", "true",
                "localhost");

        Assert.assertEquals(HttpServletResponse.SC_OK + "", actualValue);
        Assert.assertEquals(betaContent, response.getContentAsString());
        Assert.assertEquals("true", response.getHeader("isBeta"));
        Assert.assertEquals(betaMd5, response.getHeader(CONTENT_MD5));
        Assert.assertEquals("betaKey1234567", response.getHeader("Encrypted-Data-Key"));
    }

    @Test
    public void testDoGetConfigAutoTagFromDb() throws Exception {
        String autoTag = "auto-tag-test";
        String content = "1234566autotag";
        String md5 = MD5Utils.md5Hex(content, "UTF-8");
        ConfigDbFallbackService.DbConfig db = new ConfigDbFallbackService.DbConfig();
        db.setContent(content);
        db.setMd5(md5);
        db.setTag(autoTag);
        db.setEncryptedDataKey("autoTagkey");
        db.setLastModified(System.currentTimeMillis());
        db.setPullEvent("pull-tag-" + autoTag);

        String dataId = "dataId-tag";
        String group = "group";
        String tenant = "tenant";
        when(configDbFallbackService.findConfig(eq(dataId), eq(group), eq(tenant), isNull(), eq(autoTag), anyString()))
                .thenReturn(db);

        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader(VIPSERVER_TAG, autoTag);
        MockHttpServletResponse response = new MockHttpServletResponse();
        String actualValue = configServletInner.doGetConfig(request, response, dataId, group, tenant, null, "true",
                "localhost");

        Assert.assertEquals(HttpServletResponse.SC_OK + "", actualValue);
        Assert.assertEquals(content, response.getContentAsString());
        Assert.assertEquals(md5, response.getHeader(CONTENT_MD5));
        Assert.assertEquals("autoTagkey", response.getHeader("Encrypted-Data-Key"));
    }

    @Test
    public void testDoGetConfigExplicitTagNotFoundReturns404() throws Exception {
        String dataId = "dataId-no-tag";
        String group = "group";
        String tenant = "tenant";
        when(configDbFallbackService.findConfig(eq(dataId), eq(group), eq(tenant), eq("missing-tag"), isNull(),
                anyString())).thenReturn(null);

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        String actualValue = configServletInner.doGetConfig(request, response, dataId, group, tenant, "missing-tag",
                "true", "localhost");

        Assert.assertEquals(HttpServletResponse.SC_NOT_FOUND + "", actualValue);
        Assert.assertTrue(response.getContentAsString().contains("config data not exist"));
    }

    @Test
    public void testDoGetConfigNotExistReturns404() throws Exception {
        when(configDbFallbackService.findConfig(anyString(), anyString(), anyString(), Mockito.any(), Mockito.any(),
                anyString())).thenReturn(null);

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        String actualValue = configServletInner.doGetConfig(request, response, "test", "test", "test", "test", "true",
                "localhost");

        Assert.assertEquals(HttpServletResponse.SC_NOT_FOUND + "", actualValue);
    }

    /**
     * 数据库查询异常时，HTTP 读取链路必须向外暴露失败，不能静默降级为 404.
     * 当前处理器不捕获该异常，异常会继续抛给 servlet 容器；客户端应看到服务端错误，
     * 而不是用错误的“配置不存在”结果覆盖本地快照。
     */
    @Test
    public void testDoGetConfigPropagatesDbException() {
        when(configDbFallbackService.findConfig(anyString(), anyString(), anyString(), Mockito.any(), Mockito.any(),
                anyString())).thenThrow(new RuntimeException("db unavailable"));

        MockHttpServletRequest request = new MockHttpServletRequest();
        MockHttpServletResponse response = new MockHttpServletResponse();
        try {
            configServletInner.doGetConfig(request, response, "test", "test", "test", null, "true", "localhost");
            Assert.fail("数据库异常必须继续抛出，否则客户端会收到错误的 404");
        } catch (RuntimeException e) {
            Assert.assertEquals("db unavailable", e.getMessage());
        } catch (Exception other) {
            Assert.fail("expected RuntimeException but got " + other);
        }
    }
}
