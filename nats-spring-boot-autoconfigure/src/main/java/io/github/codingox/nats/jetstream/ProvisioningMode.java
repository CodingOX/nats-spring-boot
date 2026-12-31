// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

/**
 * JetStream 服务端资源（Stream / Consumer）的初始化治理策略。
 */
public enum ProvisioningMode {

    /** 仅绑定服务端已有资源，不存在则直接启动失败（Stream 默认策略，严格生产环境推荐两者均采用） */
    BIND_ONLY,

    /** 服务端不存在时按声明与默认配置创建，已存在时绝不自动修改（Consumer 默认策略；Stream 仅推荐 DEV 开启） */
    CREATE_IF_ABSENT
}
