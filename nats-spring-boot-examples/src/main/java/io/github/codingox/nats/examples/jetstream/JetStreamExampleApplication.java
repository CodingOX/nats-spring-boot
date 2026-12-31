// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.jetstream;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * JetStream 可靠消费示例应用（发布去重、AUTO 退避重投最终 ACK、MANUAL 显式确认）。
 */
@SpringBootApplication
public class JetStreamExampleApplication {

    public static void main(String[] args) {
        SpringApplication.run(JetStreamExampleApplication.class, args);
    }
}
