// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import io.github.codingox.nats.exception.NatsConfigurationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Durable 确定性命名推导兼容性测试（锁定设计文档中的 SHA-256 向量）。
 */
class DurableNameGeneratorTest {

    @Test
    void shouldMatchPublishedCompatibilityVectors() {
        assertThat(DurableNameGenerator.generate("inventory-service", "order.created"))
                .isEqualTo("inventory-service--order-created--479f51dc");
        assertThat(DurableNameGenerator.generate("inventory-service", "order-created"))
                .isEqualTo("inventory-service--order-created--a789aa24");
        assertThat(DurableNameGenerator.generate("inventory-service", "order.*"))
                .isEqualTo("inventory-service--order-any--5e45e088");
    }

    @Test
    void shouldAvoidBoundaryConcatenationCollision() {
        // 若摘要输入缺失 '\0' 分隔符，"ab" + "c" 与 "a" + "bc" 裸拼均为 "abc" 会产生哈希碰撞
        String d1 = DurableNameGenerator.generate("ab", "c");
        String d2 = DurableNameGenerator.generate("a", "bc");
        assertThat(d1).isNotEqualTo(d2);

        String hash1 = d1.substring(d1.lastIndexOf("--") + 2);
        String hash2 = d2.substring(d2.lastIndexOf("--") + 2);
        assertThat(hash1).hasSize(8);
        assertThat(hash2).hasSize(8);
        assertThat(hash1).isNotEqualTo(hash2);
    }

    @Test
    void shouldFallbackWhenSanitizedSegmentsAreEmpty() {
        String durable = DurableNameGenerator.generate("!!!", "...");
        assertThat(durable).startsWith("app--sub--");
        assertThat(durable).matches("^[A-Za-z0-9_-]+$");
    }

    @Test
    void shouldExpandMultiLevelWildcardAndTruncateLongSegments() {
        String longApp = "very-long-application-name-exceeding-thirty-two-characters";
        String durable = DurableNameGenerator.generate(longApp, "order.v1.>");
        assertThat(durable).contains("--order-v1-all--");
        assertThat(durable).matches("^[A-Za-z0-9_-]+$");
        String appPart = durable.split("--")[0];
        assertThat(appPart.length()).isLessThanOrEqualTo(32);
        assertThat(appPart).doesNotEndWith("-");
    }

    @Test
    void shouldFailFastWhenAppNameOrSubjectIsBlank() {
        assertThatThrownBy(() -> DurableNameGenerator.generate("", "order.created"))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> DurableNameGenerator.generate("   ", "order.created"))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> DurableNameGenerator.generate("inventory-service", " "))
                .isInstanceOf(NatsConfigurationException.class);
    }
}
