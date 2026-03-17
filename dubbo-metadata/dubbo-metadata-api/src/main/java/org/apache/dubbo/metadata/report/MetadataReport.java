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
package org.apache.dubbo.metadata.report;

import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.config.configcenter.ConfigItem;
import org.apache.dubbo.metadata.MappingListener;
import org.apache.dubbo.metadata.MetadataInfo;
import org.apache.dubbo.metadata.definition.model.ServiceDefinition;
import org.apache.dubbo.metadata.report.identifier.MetadataIdentifier;
import org.apache.dubbo.metadata.report.identifier.ServiceMetadataIdentifier;
import org.apache.dubbo.metadata.report.identifier.SubscriberMetadataIdentifier;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * <a href="https://cn.dubbo.apache.org/zh-cn/overview/mannual/java-sdk/reference-manual/metadata-center/overview">官方文档</a>
 * 目前支持两种元数据中心：nacos zk
 * 元数据中心为两类数据提供了存取能力
 * 1、地址发现元数据，用于应用级服务发现
 *    a、接口-应用的映射关系
 *      一对多关系，一个service name可能对应多个不同的application name
 *     由于是单个 key-value 去保存数据，在多客户端的情况下可能会存在并发覆盖的问题。
 *     因此，我们使用 nacos 中 publishConfigCas 的能力去解决该问题。
 *
 *    b、接口配置元数据
 *      作为地址发现的补充，对于spring.cloud等地址发现模式通知同步ip port等信息，
 *      dubbo还可以同步接口列表，接口定义，接口配置参数等信息，这部分内容是当前应用
 *      自身信息和接口信息计算得来。并且从性能角度，根据元数据生成revision，实现同
 *      application不同实例间的元数据聚合，最终只会存一份
 *      dubbo3默认配置：自省模式，数据不会上传到元数据中心
 *      dubbo.application.metadata-type=local
 *      dubbo.metadata-report.report-metadata=true
 *
 *      可通过设置
 *      dubbo.metadata-report.metadata-type=remote 开启元数据上报
 *
 * 2、服务运维元数据，用于外围运维系统，eg: 可视化控制台用于查询服务、测试等
 *    可通过设置 dubbo.metadata-report.report-definition=false 关闭元数据上报
 *    a、Provider 上报的元数据
 *    b、Consumer 上报的元数据
 */
public interface MetadataReport {
    /**
     * Service Definition -- START
     * Provider上报的元数据：接口的定义：方法，方法参数，返回值等
     *
     * @param providerMetadataIdentifier  {interface}:{group}:{version}:provider:{application}
     * @param serviceDefinition  interface接口定义信息
     **/
    void storeProviderMetadata(MetadataIdentifier providerMetadataIdentifier, ServiceDefinition serviceDefinition);

    String getServiceDefinition(MetadataIdentifier metadataIdentifier);

    /**
     * deprecated or need triage
     * consumer上报的元数据
     *
     * @param consumerMetadataIdentifier  {interface}:{group}:{version}:consumer:{application}
     * @param serviceParameterMap  consumerUrl的参数
     **/
    void storeConsumerMetadata(MetadataIdentifier consumerMetadataIdentifier, Map<String, String> serviceParameterMap);

    /**
     * Application Metadata -- START
     * app中接口配置元数据：ServiceConfig的配置信息
     * key: application group: revision 配置内容：该应该所有接口ServiceConfig配置信息
     **/
    default void publishAppMetadata(SubscriberMetadataIdentifier identifier, MetadataInfo metadataInfo) {}

    default void unPublishAppMetadata(SubscriberMetadataIdentifier identifier, MetadataInfo metadataInfo) {}

    default MetadataInfo getAppMetadata(SubscriberMetadataIdentifier identifier, Map<String, String> instanceMetadata) {
        return null;
    }

    List<String> getExportedURLs(ServiceMetadataIdentifier metadataIdentifier);

    void saveServiceMetadata(ServiceMetadataIdentifier metadataIdentifier, URL url);

    void removeServiceMetadata(ServiceMetadataIdentifier metadataIdentifier);

    void saveSubscribedData(SubscriberMetadataIdentifier subscriberMetadataIdentifier, Set<String> urls);

    List<String> getSubscribedURLs(SubscriberMetadataIdentifier subscriberMetadataIdentifier);

    /**
     * 获取配置项
     * ConfigItem: content+ticket(content的MD5加密值)
     */
    default ConfigItem getConfigItem(String key, String group) {
        return new ConfigItem();
    }

    /**
     * 接口-app 映射关系
     */
    default boolean registerServiceAppMapping(String serviceInterface, String defaultMappingGroup,
            String newConfigContent, Object ticket) {
        return false;
    }

    default boolean registerServiceAppMapping(String serviceKey, String application, URL url) {
        return false;
    }

    default void removeServiceAppMappingListener(String serviceKey, MappingListener listener) {}

    default Set<String> getServiceAppMapping(String serviceKey, MappingListener listener, URL url) {
        return Collections.emptySet();
    }

    default Set<String> getServiceAppMapping(String serviceKey, URL url) {
        return Collections.emptySet();
    }

    /**
     * 是否上报provider consumer的运维数据
     */
    boolean shouldReportDefinition();

    /**
     * 是否上报 ServiceConfig配置信息
     */
    boolean shouldReportMetadata();

    void destroy();
}
