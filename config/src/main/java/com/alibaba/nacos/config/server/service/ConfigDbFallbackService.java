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
import com.alibaba.nacos.common.utils.StringUtils;
import com.alibaba.nacos.config.server.constant.Constants;
import com.alibaba.nacos.config.server.model.ConfigInfoBetaWrapper;
import com.alibaba.nacos.config.server.model.ConfigInfoTagWrapper;
import com.alibaba.nacos.config.server.model.ConfigInfoWrapper;
import com.alibaba.nacos.config.server.service.repository.ConfigInfoBetaPersistService;
import com.alibaba.nacos.config.server.service.repository.ConfigInfoPersistService;
import com.alibaba.nacos.config.server.service.repository.ConfigInfoTagPersistService;
import com.alibaba.nacos.config.server.service.trace.ConfigTraceService;
import com.alibaba.nacos.config.server.utils.GroupKey2;
import com.alibaba.nacos.config.server.utils.LogUtil;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.alibaba.nacos.config.server.constant.Constants.ENCODE_UTF8;

/**
 * 统一封装配置读取和监听 md5 比较的数据库查询逻辑.
 *
 * <p>该服务用于启动不执行全量 dump 的场景。本地内存缓存只接收增量变更事件和
 * {@code DumpChangeConfigWorker} 的周期性增量扫描，因此不能代表
 * {@code config_info_beta}、{@code config_info_tag} 的完整数据视图。
 * 读取链路 {@link #findConfig} 和监听链路 {@link #compareMd5}、
 * {@link #isUptodate} 都必须实时查询数据库。
 *
 * <p>不能把 {@link ConfigCacheService#getContentMd5} 当作本地命中捷径。
 * 一旦 beta/tag 变更事件没有同步到当前节点，beta/auto-tag 客户端就可能看到
 * 旧的正式配置，或者在监听和读取之间反复循环。
 *
 * @author Nacos
 */
@Service
public class ConfigDbFallbackService {

    private final ConfigInfoPersistService configInfoPersistService;

    private final ConfigInfoBetaPersistService configInfoBetaPersistService;

    private final ConfigInfoTagPersistService configInfoTagPersistService;

    public ConfigDbFallbackService(ConfigInfoPersistService configInfoPersistService,
            ConfigInfoBetaPersistService configInfoBetaPersistService,
            ConfigInfoTagPersistService configInfoTagPersistService) {
        this.configInfoPersistService = configInfoPersistService;
        this.configInfoBetaPersistService = configInfoBetaPersistService;
        this.configInfoTagPersistService = configInfoTagPersistService;
    }

    /**
     * 将客户端提交的 md5 与服务端数据库状态进行比较.
     *
     * <p>比较始终基于数据库，而不是本地缓存。关闭周期性 beta/tag 全量 dump 后，
     * 本地没有 beta/tag 记录并不代表数据库也没有。若此时信任本地 md5，
     * beta/auto-tag 客户端可能被误判为未变更，也可能在拉取数据库内容后，
     * 下一次监听又拿本地正式配置 md5 比较，从而反复触发变更。
     *
     * <p>当前代价是每个 groupKey 一次 md5 查询。低 QPS 场景可以接受；如果后续
     * 持久层提供真正的批量查询能力，应在这里替换为批量 SELECT。
     *
     * @param ip           客户端 IP。
     * @param tag          客户端 Vipserver-Tag 请求头。
     * @param clientMd5Map 客户端提交的 md5 映射，格式为 groupKey -> md5。
     * @return 与服务端数据库状态不一致的 groupKey 列表。
     */
    public List<String> compareMd5(String ip, String tag, Map<String, String> clientMd5Map) {
        List<String> changedGroupKeys = new ArrayList<>();
        if (clientMd5Map == null || clientMd5Map.isEmpty()) {
            return changedGroupKeys;
        }
        for (Map.Entry<String, String> entry : clientMd5Map.entrySet()) {
            String groupKey = entry.getKey();
            String clientMd5 = entry.getValue();
            String serverMd5 = resolveMd5FromDb(groupKey, ip, tag);
            if (!StringUtils.equals(clientMd5, serverMd5)) {
                changedGroupKeys.add(groupKey);
            }
        }
        return changedGroupKeys;
    }

    /**
     * 判断单个 groupKey 的客户端 md5 是否与服务端数据库状态一致.
     *
     * <p>始终查询数据库。原因见 {@link #compareMd5(String, String, Map)}：
     * 关闭周期性全量 dump 后，本地缓存不能作为 beta/tag 的完整视图。
     *
     * @param groupKey 配置 groupKey。
     * @param md5      客户端 md5。
     * @param ip       客户端 IP。
     * @param tag      客户端 Vipserver-Tag 请求头。
     * @return 如果 md5 与服务端数据库状态一致，则返回 {@code true}。
     */
    public boolean isUptodate(String groupKey, String md5, String ip, String tag) {
        String serverMd5 = resolveMd5FromDb(groupKey, ip, tag);
        return StringUtils.equals(md5, serverMd5);
    }

    private String resolveMd5FromDb(String groupKey, String ip, String tag) {
        try {
            String[] pair = GroupKey2.parseKey(groupKey);
            String dataId = pair[0];
            String group = pair[1];
            String tenant = pair.length > 2 ? pair[2] : StringUtils.EMPTY;
            return findServerMd5(dataId, group, tenant, ip, tag);
        } catch (RuntimeException e) {
            LogUtil.DEFAULT_LOG.warn(
                    "[db-fallback] resolve md5 from database failed, treat as changed. groupKey={}", groupKey, e);
            // 返回一个不可能匹配真实 md5 的哨兵值，强制客户端重新拉取配置。
            // 重新拉取会走同一条数据库读取链路，并暴露真实错误；这比异常时误报
            // “未变更”更安全，避免客户端长期停留在旧视图。
            return Constants.NULL + "-db-error-" + System.nanoTime();
        }
    }

    private String findServerMd5(String dataId, String group, String tenant, String clientIp, String tag) {
        // beta 优先级最高，且只有 beta 记录携带 IP 白名单。
        // 如果客户端不在 beta IP 范围内，再回退到 tag 或正式配置。
        // 这里不能吞掉 beta/tag 查询异常。数据库异常与“记录不存在”语义不同：
        // 若把异常误判为没有 beta，就可能给 beta 客户端返回正式配置 md5。
        // 异常向外抛出后，外层会返回哨兵值，让监听链路报告变更，并促使客户端
        // 重新拉取配置，在读取链路暴露真实错误。
        ConfigInfoBetaWrapper betaConfig = configInfoBetaPersistService.findConfigInfo4Beta(dataId, group, tenant);
        if (betaConfig != null && isBetaIp(betaConfig.getBetaIps(), clientIp)) {
            return resolveMd5(betaConfig.getMd5(), betaConfig.getContent());
        }

        if (StringUtils.isNotBlank(tag)) {
            ConfigInfoTagWrapper tagConfig = configInfoTagPersistService.findConfigInfo4Tag(dataId, group, tenant, tag);
            if (tagConfig != null) {
                return resolveMd5(tagConfig.getMd5(), tagConfig.getContent());
            }
        }

        // 不能使用 findConfigInfoState：该 SQL 不查询 md5 列，只返回基础字段，
        // RowMapper 又会吞掉缺失列。若使用它，冷缓存下的正式配置会被误判为变更，
        // 触发通知和拉取循环。这里使用 findConfigInfo，并按读取链路和 dump 链路
        // 相同方式基于 content 重新计算 md5。
        ConfigInfoWrapper formalConfig = configInfoPersistService.findConfigInfo(dataId, group, tenant);
        if (formalConfig == null) {
            return Constants.NULL;
        }
        return resolveMd5(formalConfig.getMd5(), formalConfig.getContent());
    }

    /**
     * 按照与原本地缓存读取一致的 beta、tag 优先级从数据库查询配置.
     *
     * @param dataId   配置 dataId。
     * @param group    配置 group。
     * @param tenant   命名空间 ID。
     * @param tag      请求显式指定的 tag。
     * @param autoTag  Vipserver-Tag 请求头。
     * @param clientIp 客户端 IP。
     * @return 解析后的 DbConfig；未找到时返回 {@code null}。
     */
    public DbConfig findConfig(String dataId, String group, String tenant, String tag, String autoTag,
            String clientIp) {
        DbConfig betaConfig = findBetaConfig(dataId, group, tenant, clientIp);
        if (betaConfig != null) {
            return betaConfig;
        }

        if (StringUtils.isNotBlank(tag)) {
            return findTagConfig(dataId, group, tenant, tag);
        }

        if (StringUtils.isNotBlank(autoTag)) {
            DbConfig tagConfig = findTagConfig(dataId, group, tenant, autoTag);
            if (tagConfig != null) {
                return tagConfig;
            }
        }

        return findFormalConfig(dataId, group, tenant);
    }

    /**
     * 从数据库查询 beta 配置.
     *
     * @param dataId   配置 dataId。
     * @param group    配置 group。
     * @param tenant   命名空间 ID。
     * @param clientIp 客户端 IP。
     * @return beta 配置；未找到或客户端不在 beta IP 白名单时返回 {@code null}。
     */
    public DbConfig findBetaConfig(String dataId, String group, String tenant, String clientIp) {
        // 这里不能捕获 RuntimeException。查询失败不等同于“没有 beta 记录”，
        // 静默降级会让 beta 客户端看到正式配置。上层读取处理器会把异常转换为
        // FAIL 响应，让客户端得到明确错误，避免用错误结果覆盖本地快照。
        ConfigInfoBetaWrapper betaConfig = configInfoBetaPersistService.findConfigInfo4Beta(dataId, group, tenant);
        if (betaConfig == null || !isBetaIp(betaConfig.getBetaIps(), clientIp)) {
            return null;
        }
        DbConfig dbConfig = new DbConfig();
        dbConfig.setContent(betaConfig.getContent());
        dbConfig.setMd5(resolveMd5(betaConfig.getMd5(), betaConfig.getContent()));
        dbConfig.setType(betaConfig.getType());
        dbConfig.setLastModified(betaConfig.getLastModified());
        dbConfig.setEncryptedDataKey(betaConfig.getEncryptedDataKey());
        dbConfig.setBeta(true);
        dbConfig.setPullEvent(ConfigTraceService.PULL_EVENT_BETA);
        // config_info_beta 没有 type 列，Wrapper 中 type 通常为空。
        // 为了保持 Content-Type/config_type 响应头正确，从正式配置补齐类型。
        // 这里会额外查询一次正式配置，但只发生在 beta 读取场景，当前场景可接受。
        fillFormalTypeIfNecessary(dbConfig, dataId, group, tenant);
        return dbConfig;
    }

    /**
     * 从数据库查询 tag 配置.
     *
     * @param dataId 配置 dataId。
     * @param group  配置 group。
     * @param tenant 命名空间 ID。
     * @param tag    tag 名称。
     * @return tag 配置；未找到时返回 {@code null}。
     */
    public DbConfig findTagConfig(String dataId, String group, String tenant, String tag) {
        // 与 findBetaConfig 一致，这里不能吞掉 RuntimeException。
        // tag 查询失败必须暴露为 FAIL，而不是误报 404，避免客户端用错误的
        // “配置不存在”结果覆盖本地快照。
        ConfigInfoTagWrapper tagConfig = configInfoTagPersistService.findConfigInfo4Tag(dataId, group, tenant, tag);
        if (tagConfig == null) {
            return null;
        }
        DbConfig dbConfig = new DbConfig();
        dbConfig.setContent(tagConfig.getContent());
        dbConfig.setMd5(resolveMd5(tagConfig.getMd5(), tagConfig.getContent()));
        dbConfig.setType(tagConfig.getType());
        dbConfig.setLastModified(tagConfig.getLastModified());
        dbConfig.setEncryptedDataKey(tagConfig.getEncryptedDataKey());
        dbConfig.setTag(tag);
        dbConfig.setPullEvent(ConfigTraceService.PULL_EVENT_TAG + "-" + tag);
        // config_info_tag 同样没有 type 列，按 beta 逻辑从正式配置补齐类型。
        fillFormalTypeIfNecessary(dbConfig, dataId, group, tenant);
        return dbConfig;
    }

    private void fillFormalTypeIfNecessary(DbConfig dbConfig, String dataId, String group, String tenant) {
        if (StringUtils.isNotBlank(dbConfig.getType())) {
            return;
        }
        try {
            ConfigInfoWrapper formalConfig = configInfoPersistService.findConfigInfo(dataId, group, tenant);
            if (formalConfig != null && StringUtils.isNotBlank(formalConfig.getType())) {
                dbConfig.setType(formalConfig.getType());
            }
        } catch (RuntimeException e) {
            LogUtil.DEFAULT_LOG.warn(
                    "[db-fallback] query formal type for beta/tag fallback failed. dataId={}, group={}, tenant={}",
                    dataId, group, tenant, e);
        }
    }

    private DbConfig findFormalConfig(String dataId, String group, String tenant) {
        ConfigInfoWrapper configInfo = configInfoPersistService.findConfigInfo(dataId, group, tenant);
        if (configInfo == null) {
            return null;
        }
        DbConfig dbConfig = new DbConfig();
        dbConfig.setContent(configInfo.getContent());
        dbConfig.setMd5(resolveMd5(configInfo.getMd5(), configInfo.getContent()));
        dbConfig.setType(configInfo.getType());
        dbConfig.setLastModified(configInfo.getLastModified());
        dbConfig.setEncryptedDataKey(configInfo.getEncryptedDataKey());
        dbConfig.setPullEvent(ConfigTraceService.PULL_EVENT);
        return dbConfig;
    }

    private String resolveMd5(String md5, String content) {
        // 优先基于 content 重新计算 md5，确保返回给客户端的 md5 与实际内容一致，
        // 不受数据库行最后一次写入方式影响。
        if (content != null) {
            return MD5Utils.md5Hex(content, ENCODE_UTF8);
        }
        return StringUtils.isBlank(md5) ? Constants.NULL : md5;
    }

    private boolean isBetaIp(String betaIps, String clientIp) {
        if (StringUtils.isBlank(betaIps) || StringUtils.isBlank(clientIp)) {
            return false;
        }
        for (String betaIp : betaIps.split(",")) {
            if (clientIp.equals(betaIp.trim())) {
                return true;
            }
        }
        return false;
    }

    public static class DbConfig {

        private String content;

        private String md5;

        private String type;

        private long lastModified;

        private String encryptedDataKey;

        private boolean beta;

        private String tag;

        private String pullEvent;

        public String getContent() {
            return content;
        }

        public void setContent(String content) {
            this.content = content;
        }

        public String getMd5() {
            return md5;
        }

        public void setMd5(String md5) {
            this.md5 = md5;
        }

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public long getLastModified() {
            return lastModified;
        }

        public void setLastModified(long lastModified) {
            this.lastModified = lastModified;
        }

        public String getEncryptedDataKey() {
            return encryptedDataKey;
        }

        public void setEncryptedDataKey(String encryptedDataKey) {
            this.encryptedDataKey = encryptedDataKey;
        }

        public boolean isBeta() {
            return beta;
        }

        public void setBeta(boolean beta) {
            this.beta = beta;
        }

        public String getTag() {
            return tag;
        }

        public void setTag(String tag) {
            this.tag = tag;
        }

        public String getPullEvent() {
            return pullEvent;
        }

        public void setPullEvent(String pullEvent) {
            this.pullEvent = pullEvent;
        }
    }
}
