// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.requestreply;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Core Request-Reply（含中文 UTF-8 错误回包）示例应用。
 */
@SpringBootApplication
public class RequestReplyExampleApplication {

    public static void main(String[] args) {
        SpringApplication.run(RequestReplyExampleApplication.class, args);
    }
}
