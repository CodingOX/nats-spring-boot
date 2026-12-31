// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.nonweb;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 非 Web 应用开箱即用示例（无需 {@code spring-web} 与任何 {@code @Enable*} 注解）。
 */
@SpringBootApplication
public class NonWebNatsExampleApplication {

    public static void main(String[] args) {
        SpringApplication.run(NonWebNatsExampleApplication.class, args);
    }
}
