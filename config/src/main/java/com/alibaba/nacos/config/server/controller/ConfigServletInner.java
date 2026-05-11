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

import com.alibaba.nacos.api.model.v2.ErrorCode;
import com.alibaba.nacos.api.model.v2.Result;
import com.alibaba.nacos.common.constant.HttpHeaderConsts;
import com.alibaba.nacos.common.http.param.MediaType;
import com.alibaba.nacos.common.utils.JacksonUtils;
import com.alibaba.nacos.common.utils.Pair;
import com.alibaba.nacos.common.utils.StringUtils;
import com.alibaba.nacos.config.server.constant.Constants;
import com.alibaba.nacos.config.server.enums.FileTypeEnum;
import com.alibaba.nacos.config.server.service.ConfigDbFallbackService;
import com.alibaba.nacos.config.server.service.LongPollingService;
import com.alibaba.nacos.config.server.service.trace.ConfigTraceService;
import com.alibaba.nacos.config.server.utils.GroupKey2;
import com.alibaba.nacos.config.server.utils.LogUtil;
import com.alibaba.nacos.config.server.utils.MD5Util;
import com.alibaba.nacos.config.server.utils.Protocol;
import com.alibaba.nacos.config.server.utils.RequestUtil;
import com.alibaba.nacos.config.server.utils.TimeUtils;
import com.alibaba.nacos.plugin.encryption.handler.EncryptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;


/**
 * ConfigServlet inner for aop.
 *
 * @author Nacos
 */
@Service
public class ConfigServletInner {

    private static final int START_LONG_POLLING_VERSION_NUM = 204;

    private static final Logger LOGGER = LoggerFactory.getLogger(ConfigServletInner.class);

    private final LongPollingService longPollingService;

    private final ConfigDbFallbackService configDbFallbackService;

    public ConfigServletInner(LongPollingService longPollingService, ConfigDbFallbackService configDbFallbackService) {
        this.longPollingService = longPollingService;
        this.configDbFallbackService = configDbFallbackService;
    }

    /**
     * long polling the config.
     */
    public String doPollingConfig(HttpServletRequest request, HttpServletResponse response,
            Map<String, String> clientMd5Map, int probeRequestSize) throws IOException {

        // Long polling.
        if (LongPollingService.isSupportLongPolling(request)) {
            longPollingService.addLongPollingClient(request, response, clientMd5Map, probeRequestSize);
            return HttpServletResponse.SC_OK + "";
        }

        // Compatible with short polling logic.
        List<String> changedGroups = configDbFallbackService.compareMd5(RequestUtil.getRemoteIp(request),
                request.getHeader("Vipserver-Tag"), clientMd5Map);

        // Compatible with short polling result.
        String oldResult = MD5Util.compareMd5OldResult(changedGroups);
        String newResult = MD5Util.compareMd5ResultString(changedGroups);

        String version = request.getHeader(Constants.CLIENT_VERSION_HEADER);
        if (version == null) {
            version = "2.0.0";
        }
        int versionNum = Protocol.getVersionNumber(version);

        // Before 2.0.4 version, return value is put into header.
        if (versionNum < START_LONG_POLLING_VERSION_NUM) {
            response.addHeader(Constants.PROBE_MODIFY_RESPONSE, oldResult);
            response.addHeader(Constants.PROBE_MODIFY_RESPONSE_NEW, newResult);
        } else {
            request.setAttribute("content", newResult);
        }

        // Disable cache.
        response.setHeader("Pragma", "no-cache");
        response.setDateHeader("Expires", 0);
        response.setHeader("Cache-Control", "no-cache,no-store");
        response.setStatus(HttpServletResponse.SC_OK);
        return HttpServletResponse.SC_OK + "";
    }

    /**
     * Execute to get config [API V1].
     */
    public String doGetConfig(HttpServletRequest request, HttpServletResponse response, String dataId, String group,
            String tenant, String tag, String isNotify, String clientIp) throws IOException, ServletException {
        return doGetConfig(request, response, dataId, group, tenant, tag, isNotify, clientIp, false);
    }

    /**
     * Execute to get config [API V1] or [API V2].
     *
     * <p>读取链路直接查询数据库，避免监听链路使用数据库 md5，而读取链路返回
     * 本地旧内容，导致客户端在“已变更通知”和“拉取旧内容”之间反复循环。
     * 本地缓存和磁盘快照仍由 {@code DumpProcessor} 维护，用于触发
     * {@code LocalDataChangeEvent} 唤醒长轮询客户端，但不再参与读取判定。
     */
    public String doGetConfig(HttpServletRequest request, HttpServletResponse response, String dataId, String group,
            String tenant, String tag, String isNotify, String clientIp, boolean isV2) throws IOException {

        boolean notify = StringUtils.isNotBlank(isNotify) && Boolean.parseBoolean(isNotify);

        if (isV2) {
            response.setHeader(HttpHeaderConsts.CONTENT_TYPE, MediaType.APPLICATION_JSON);
        }

        final String groupKey = GroupKey2.getKey(dataId, group, tenant);
        String autoTag = request.getHeader(com.alibaba.nacos.api.common.Constants.VIPSERVER_TAG);
        String requestIpApp = RequestUtil.getAppName(request);
        final String requestIp = RequestUtil.getRemoteIp(request);

        return getConfigFromDb(response, dataId, group, tenant, tag, autoTag, clientIp, requestIpApp, requestIp, notify,
                isV2, groupKey);
    }

    private String getConfigFromDb(HttpServletResponse response, String dataId, String group, String tenant, String tag,
            String autoTag, String clientIp, String requestIpApp, String requestIp, boolean notify, boolean isV2,
            String groupKey) throws IOException {
        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, tag,
                autoTag, clientIp);
        if (dbConfig == null || dbConfig.getContent() == null) {
            ConfigTraceService.logPullEvent(dataId, group, tenant, requestIpApp, -1, ConfigTraceService.PULL_EVENT,
                    ConfigTraceService.PULL_TYPE_NOTFOUND, -1, requestIp, notify, "http");
            return get404Result(response, isV2);
        }
        return writeConfigFromDb(response, dataId, group, tenant, tag, requestIpApp, requestIp, notify, isV2, groupKey,
                dbConfig, clientIp);
    }

    private String writeConfigFromDb(HttpServletResponse response, String dataId, String group, String tenant, String tag,
            String requestIpApp, String requestIp, boolean notify, boolean isV2, String groupKey,
            ConfigDbFallbackService.DbConfig dbConfig, String clientIp) throws IOException {

        String configType = StringUtils.isBlank(dbConfig.getType()) ? FileTypeEnum.TEXT.getFileType()
                : dbConfig.getType();
        response.setHeader(com.alibaba.nacos.api.common.Constants.CONFIG_TYPE, configType);
        FileTypeEnum fileTypeEnum = FileTypeEnum.getFileTypeEnumByFileExtensionOrFileType(configType);
        response.setHeader(HttpHeaderConsts.CONTENT_TYPE,
                isV2 ? MediaType.APPLICATION_JSON : fileTypeEnum.getContentType());
        response.setHeader(Constants.CONTENT_MD5, dbConfig.getMd5());
        response.setHeader("Pragma", "no-cache");
        response.setDateHeader("Expires", 0);
        response.setHeader("Cache-Control", "no-cache,no-store");
        response.setDateHeader("Last-Modified", dbConfig.getLastModified());
        if (dbConfig.getEncryptedDataKey() != null) {
            response.setHeader("Encrypted-Data-Key", dbConfig.getEncryptedDataKey());
        }
        if (dbConfig.isBeta()) {
            response.setHeader("isBeta", "true");
        } else if (StringUtils.isBlank(tag) && StringUtils.isNotBlank(dbConfig.getTag())) {
            response.setHeader(com.alibaba.nacos.api.common.Constants.VIPSERVER_TAG,
                    URLEncoder.encode(dbConfig.getTag(), StandardCharsets.UTF_8.displayName()));
        }

        Pair<String, String> pair = EncryptionHandler.decryptHandler(dataId, dbConfig.getEncryptedDataKey(),
                dbConfig.getContent());
        PrintWriter out = response.getWriter();
        if (isV2) {
            out.print(JacksonUtils.toJson(Result.success(pair.getSecond())));
        } else {
            out.print(pair.getSecond());
        }
        out.flush();
        out.close();

        LogUtil.PULL_CHECK_LOG.warn("{}|{}|{}|{}", groupKey, requestIp, dbConfig.getMd5(),
                TimeUtils.getCurrentTimeStr());
        final long delayed = notify ? -1 : System.currentTimeMillis() - dbConfig.getLastModified();
        ConfigTraceService.logPullEvent(dataId, group, tenant, requestIpApp, dbConfig.getLastModified(),
                dbConfig.getPullEvent(), ConfigTraceService.PULL_TYPE_OK, delayed, clientIp, notify, "http");
        return HttpServletResponse.SC_OK + "";
    }

    private String get404Result(HttpServletResponse response, boolean isV2) throws IOException {
        response.setStatus(HttpServletResponse.SC_NOT_FOUND);
        PrintWriter writer = response.getWriter();
        if (isV2) {
            writer.println(JacksonUtils.toJson(Result.failure(ErrorCode.RESOURCE_NOT_FOUND, "config data not exist")));
        } else {
            writer.println("config data not exist");
        }
        return HttpServletResponse.SC_NOT_FOUND + "";
    }

}
