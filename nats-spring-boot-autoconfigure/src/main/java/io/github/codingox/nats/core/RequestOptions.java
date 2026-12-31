// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.time.Duration;

import io.nats.client.impl.Headers;
import org.springframework.lang.Nullable;

/**
 * 单次 Core NATS Request-Reply 调用的可选覆盖参数。
 */
public record RequestOptions(
        @Nullable Duration timeout,
        @Nullable Headers headers
) {

    public static RequestOptions ofTimeout(Duration timeout) {
        return new RequestOptions(timeout, null);
    }

    public static RequestOptions ofHeaders(Headers headers) {
        return new RequestOptions(null, headers);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        @Nullable
        private Duration timeout;
        @Nullable
        private Headers headers;

        private Builder() {
        }

        public Builder timeout(@Nullable Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public Builder headers(@Nullable Headers headers) {
            this.headers = headers;
            return this;
        }

        public RequestOptions build() {
            return new RequestOptions(timeout, headers);
        }
    }
}
