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
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.remote.request.RequestMeta;
import com.alibaba.nacos.api.remote.response.ResponseCode;
import com.alibaba.nacos.auth.annotation.Secured;
import com.alibaba.nacos.common.utils.StringUtils;
import com.alibaba.nacos.config.server.service.ConfigDbFallbackService;
import com.alibaba.nacos.config.server.service.trace.ConfigTraceService;
import com.alibaba.nacos.config.server.utils.GroupKey2;
import com.alibaba.nacos.config.server.utils.LogUtil;
import com.alibaba.nacos.config.server.utils.TimeUtils;
import com.alibaba.nacos.core.control.TpsControl;
import com.alibaba.nacos.core.paramcheck.ExtractorManager;
import com.alibaba.nacos.core.paramcheck.impl.ConfigRequestParamExtractor;
import com.alibaba.nacos.core.remote.RequestHandler;
import com.alibaba.nacos.plugin.auth.constant.ActionTypes;
import com.alibaba.nacos.plugin.auth.constant.SignType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.net.URLEncoder;

import static com.alibaba.nacos.config.server.constant.Constants.ENCODE_UTF8;
import static com.alibaba.nacos.config.server.utils.RequestUtil.CLIENT_APPNAME_HEADER;

/**
 * ConfigQueryRequestHandler.
 *
 * @author liuzunfei
 * @version $Id: ConfigQueryRequestHandler.java, v 0.1 2020年07月14日 9:54 AM liuzunfei Exp $
 */
@Component
public class ConfigQueryRequestHandler extends RequestHandler<ConfigQueryRequest, ConfigQueryResponse> {

    @Autowired
    private ConfigDbFallbackService configDbFallbackService;

    public ConfigQueryRequestHandler() {
    }

    @Override
    @TpsControl(pointName = "ConfigQuery")
    @Secured(action = ActionTypes.READ, signType = SignType.CONFIG)
    @ExtractorManager.Extractor(rpcExtractor = ConfigRequestParamExtractor.class)
    public ConfigQueryResponse handle(ConfigQueryRequest request, RequestMeta meta) throws NacosException {

        try {
            return getContext(request, meta, request.isNotify());
        } catch (Exception e) {
            return ConfigQueryResponse.buildFailResponse(ResponseCode.FAIL.getCode(), e.getMessage());
        }

    }

    private ConfigQueryResponse getContext(ConfigQueryRequest configQueryRequest, RequestMeta meta, boolean notify)
            throws Exception {
        // 读取链路直接查询数据库，原因如下：
        // 1. 监听链路已经通过 ConfigDbFallbackService.compareMd5 获取数据库 md5。
        // 2. 如果读取链路仍返回本地旧内容，客户端会拿到“数据库 md5 + 本地旧内容”，
        //    下一次监听仍会被判定为变更，形成通知和拉取的循环。
        // 3. 本地缓存和磁盘快照仍由 DumpProcessor 维护，用于唤醒长轮询客户端，
        //    但不再作为读取结果的依据。
        String dataId = configQueryRequest.getDataId();
        String group = configQueryRequest.getGroup();
        String tenant = configQueryRequest.getTenant();
        String clientIp = meta.getClientIp();
        String tag = configQueryRequest.getTag();
        String groupKey = GroupKey2.getKey(dataId, group, tenant);
        String autoTag = configQueryRequest.getHeader(com.alibaba.nacos.api.common.Constants.VIPSERVER_TAG);
        String requestIpApp = meta.getLabels().get(CLIENT_APPNAME_HEADER);

        return getConfigFromDb(dataId, group, tenant, tag, autoTag, clientIp, requestIpApp, notify, groupKey);
    }

    private ConfigQueryResponse getConfigFromDb(String dataId, String group, String tenant, String tag, String autoTag,
            String clientIp, String requestIpApp, boolean notify, String groupKey) throws Exception {
        ConfigDbFallbackService.DbConfig dbConfig = configDbFallbackService.findConfig(dataId, group, tenant, tag,
                autoTag, clientIp);
        if (dbConfig == null || dbConfig.getContent() == null) {
            ConfigQueryResponse response = new ConfigQueryResponse();
            // 保持原有 NOT_FOUND 响应语义：显式请求 tag 时，将 tag 带回响应，
            // 便于客户端和 trace 日志确认本次缺失的是哪个 tag。
            if (StringUtils.isNotBlank(tag)) {
                response.setTag(tag);
            }
            ConfigTraceService.logPullEvent(dataId, group, tenant, requestIpApp, -1, ConfigTraceService.PULL_EVENT,
                    ConfigTraceService.PULL_TYPE_NOTFOUND, -1, clientIp, notify, "grpc");
            response.setErrorInfo(ConfigQueryResponse.CONFIG_NOT_FOUND, "config data not exist");
            return response;
        }
        return buildConfigFromDbResponse(dataId, group, tenant, tag, clientIp, requestIpApp, notify, groupKey,
                dbConfig);
    }

    private ConfigQueryResponse buildConfigFromDbResponse(String dataId, String group, String tenant, String tag,
            String clientIp, String requestIpApp, boolean notify, String groupKey,
            ConfigDbFallbackService.DbConfig dbConfig) throws Exception {
        ConfigQueryResponse response = new ConfigQueryResponse();

        response.setContentType(StringUtils.isBlank(dbConfig.getType()) ? "text" : dbConfig.getType());
        response.setMd5(dbConfig.getMd5());
        response.setEncryptedDataKey(dbConfig.getEncryptedDataKey());
        response.setContent(dbConfig.getContent());
        response.setLastModified(dbConfig.getLastModified());
        if (dbConfig.isBeta()) {
            response.setBeta(true);
        } else if (StringUtils.isNotBlank(dbConfig.getTag())) {
            response.setTag(StringUtils.isBlank(tag) ? URLEncoder.encode(dbConfig.getTag(), ENCODE_UTF8)
                    : dbConfig.getTag());
        }
        response.setResultCode(ResponseCode.SUCCESS.getCode());
        LogUtil.PULL_CHECK_LOG.warn("{}|{}|{}|{}", groupKey, clientIp, dbConfig.getMd5(),
                TimeUtils.getCurrentTimeStr());

        final long delayed = notify ? -1 : System.currentTimeMillis() - dbConfig.getLastModified();
        ConfigTraceService.logPullEvent(dataId, group, tenant, requestIpApp, dbConfig.getLastModified(),
                dbConfig.getPullEvent(), ConfigTraceService.PULL_TYPE_OK, delayed, clientIp, notify, "grpc");
        return response;
    }

}
