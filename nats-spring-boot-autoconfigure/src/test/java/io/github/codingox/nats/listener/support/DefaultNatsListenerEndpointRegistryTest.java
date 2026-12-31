// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener.support;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.codingox.nats.connection.NatsConnectionLifecycle;
import io.github.codingox.nats.exception.NatsConfigurationException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DefaultNatsListenerEndpointRegistry} 生命周期与并发停机状态机单元测试。
 */
class DefaultNatsListenerEndpointRegistryTest {

    @Test
    void shouldRegisterRejectDuplicateIdAndExposeImmutableIds() {
        DefaultNatsListenerEndpointRegistry registry = new DefaultNatsListenerEndpointRegistry(Duration.ofSeconds(5));
        StubContainer c1 = new StubContainer("orders", true);
        StubContainer dup = new StubContainer("orders", false);

        registry.registerContainer(c1);

        assertThat(registry.containsListener("orders")).isTrue();
        assertThat(registry.containsListener("missing")).isFalse();
        assertThat(registry.getListenerIds()).containsExactly("orders");
        assertThatThrownBy(() -> registry.getListenerIds().add("hack"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> registry.registerContainer(dup))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("orders");
    }

    @Test
    void shouldRespectAutoStartupManualStartStopAndDynamicIsRunning() {
        DefaultNatsListenerEndpointRegistry registry = new DefaultNatsListenerEndpointRegistry(Duration.ofSeconds(5));
        StubContainer auto = new StubContainer("auto-sub", true);
        StubContainer manual = new StubContainer("manual-sub", false);
        registry.registerContainer(auto);
        registry.registerContainer(manual);

        assertThat(registry.getPhase()).isGreaterThan(0).isGreaterThan(NatsConnectionLifecycle.PHASE);
        assertThat(registry.isRunning()).isFalse();

        registry.start();
        assertThat(auto.isRunning()).isTrue();
        assertThat(manual.isRunning()).isFalse();
        assertThat(registry.isRunning("auto-sub")).isTrue();
        assertThat(registry.isRunning("manual-sub")).isFalse();
        assertThat(registry.isRunning()).isTrue();

        // 停止自动容器后，所有容器均停止，isRunning 应为 false
        registry.stop("auto-sub");
        assertThat(registry.isRunning()).isFalse();
        // 幂等重复 stop 不报错
        registry.stop("auto-sub");
        assertThat(auto.stopCount.get()).isEqualTo(1);

        // 手动启动 autoStartup=false 的容器后，isRunning 必须返回 true 以便 Spring 停机时触发 stop()
        registry.start("manual-sub");
        assertThat(registry.isRunning("manual-sub")).isTrue();
        assertThat(registry.isRunning()).isTrue();
        // 幂等重复 start 不报错
        registry.start("manual-sub");
        assertThat(manual.startCount.get()).isEqualTo(1);

        // startAll 启动全部（含已停止的 auto-sub）
        registry.startAll();
        assertThat(registry.isRunning("auto-sub")).isTrue();
        assertThat(registry.isRunning("manual-sub")).isTrue();

        registry.stopAll();
        assertThat(registry.isRunning()).isFalse();
        assertThat(auto.isRunning()).isFalse();
        assertThat(manual.isRunning()).isFalse();
    }

    @Test
    void shouldRejectUnknownListenerId() {
        DefaultNatsListenerEndpointRegistry registry = new DefaultNatsListenerEndpointRegistry(Duration.ofSeconds(5));

        assertThatThrownBy(() -> registry.isRunning("unknown"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown");
        assertThatThrownBy(() -> registry.start("unknown"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown");
        assertThatThrownBy(() -> registry.stop("unknown"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown");
    }

    @Test
    void shouldStopRunningContainersConcurrentlyWithinSharedTimeout() {
        DefaultNatsListenerEndpointRegistry registry = new DefaultNatsListenerEndpointRegistry(Duration.ofMillis(600));
        CountDownLatch bothStopping = new CountDownLatch(2);
        List<Duration> observedTimeouts = new CopyOnWriteArrayList<>();

        ManagedListenerContainer slow1 = createBarrierContainer("slow-1", bothStopping, observedTimeouts);
        ManagedListenerContainer slow2 = createBarrierContainer("slow-2", bothStopping, observedTimeouts);
        registry.registerContainer(slow1);
        registry.registerContainer(slow2);
        registry.start();

        long startNanos = System.nanoTime();
        registry.stop();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        // 若串行 stop，bothStopping 永远无法同时到达 2 且耗时超过 600ms
        assertThat(bothStopping.getCount()).isZero();
        assertThat(elapsedMs).isLessThan(500);
        assertThat(observedTimeouts).hasSize(2)
                .allSatisfy(timeout -> assertThat(timeout).isPositive().isLessThanOrEqualTo(Duration.ofMillis(600)));
        assertThat(registry.isRunning()).isFalse();
        registry.destroy();
    }

    @Test
    void shouldRejectStartAndRegisterAfterDestroy() {
        DefaultNatsListenerEndpointRegistry registry = new DefaultNatsListenerEndpointRegistry(Duration.ofSeconds(5));
        registry.registerContainer(new StubContainer("c1", true));
        registry.start();
        registry.destroy();

        assertThatThrownBy(() -> registry.start("c1"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("destroyed");
        assertThatThrownBy(registry::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("destroyed");
        assertThatThrownBy(registry::startAll)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("destroyed");
        assertThatThrownBy(() -> registry.registerContainer(new StubContainer("c2", true)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("destroyed");
    }

    @Test
    void shouldReportRunningAndWaitForStoppingContainerInStopAll() throws Exception {
        DefaultNatsListenerEndpointRegistry registry = new DefaultNatsListenerEndpointRegistry(Duration.ofSeconds(2));
        io.nats.client.Connection connection = org.mockito.Mockito.mock(io.nats.client.Connection.class);
        io.nats.client.Dispatcher dispatcher = org.mockito.Mockito.mock(io.nats.client.Dispatcher.class);
        CountDownLatch closeEntered = new CountDownLatch(1);
        CountDownLatch allowCloseReturn = new CountDownLatch(1);
        org.mockito.Mockito.when(connection.createDispatcher(org.mockito.ArgumentMatchers.any()))
                .thenReturn(dispatcher);
        org.mockito.Mockito.doAnswer(inv -> {
            closeEntered.countDown();
            allowCloseReturn.await(2, TimeUnit.SECONDS);
            return null;
        }).when(connection).closeDispatcher(dispatcher);

        class NoopHandler {
            void onMessage(String body) {
            }
        }
        NoopHandler handler = new NoopHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, NoopHandler.class.getDeclaredMethod("onMessage", String.class), NoopHandler.class,
                ListenerInvocationMode.CORE_LISTENER,
                new io.github.codingox.nats.codec.JacksonNatsMessageCodec(new com.fasterxml.jackson.databind.ObjectMapper()),
                s -> s);
        io.github.codingox.nats.core.CoreNatsListenerContainer container =
                new io.github.codingox.nats.core.CoreNatsListenerContainer(
                        "draining", "evt.drain", null, ListenerInvocationMode.CORE_LISTENER,
                        true, 1, 4, null, Duration.ofSeconds(2),
                        connection, invoker, null, registry.getSharedTimer());

        registry.registerContainer(container);
        registry.start();
        assertThat(registry.isRunning("draining")).isTrue();
        assertThat(registry.isRunning()).isTrue();

        CountDownLatch firstStopDone = new CountDownLatch(1);
        Thread.ofVirtual().start(() -> {
            container.stop(Duration.ofSeconds(2));
            firstStopDone.countDown();
        });
        assertThat(closeEntered.await(2, TimeUnit.SECONDS)).isTrue();
        // 此时容器已进入 STOPPING（isRunning()==false 且正在 closeDispatcher/排水）
        assertThat(registry.isRunning("draining")).isFalse();

        boolean registryRunningWhileStopping = registry.isRunning();

        CountDownLatch stopAllDone = new CountDownLatch(1);
        Thread.ofVirtual().start(() -> {
            registry.stopAll();
            stopAllDone.countDown();
        });
        boolean stopAllReturnedEarly = stopAllDone.await(120, TimeUnit.MILLISECONDS);

        allowCloseReturn.countDown();
        assertThat(firstStopDone.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(stopAllDone.await(2, TimeUnit.SECONDS)).isTrue();

        assertThat(registryRunningWhileStopping).isTrue();
        assertThat(stopAllReturnedEarly).isFalse();
        assertThat(registry.isRunning()).isFalse();
        registry.destroy();
    }

    private static ManagedListenerContainer createBarrierContainer(
            String id,
            CountDownLatch bothStopping,
            List<Duration> observedTimeouts) {
        AtomicBoolean running = new AtomicBoolean(false);
        return new ManagedListenerContainer() {
            @Override
            public String getId() {
                return id;
            }

            @Override
            public boolean isAutoStartup() {
                return true;
            }

            @Override
            public boolean isRunning() {
                return running.get();
            }

            @Override
            public void start() {
                running.set(true);
            }

            @Override
            public void stop(Duration timeout) {
                observedTimeouts.add(timeout);
                bothStopping.countDown();
                try {
                    bothStopping.await(400, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                } finally {
                    running.set(false);
                }
            }
        };
    }

    private static final class StubContainer implements ManagedListenerContainer {
        private final String id;
        private final boolean autoStartup;
        private final AtomicBoolean running = new AtomicBoolean(false);
        private final AtomicInteger startCount = new AtomicInteger();
        private final AtomicInteger stopCount = new AtomicInteger();
        private final AtomicReference<Duration> lastTimeout = new AtomicReference<>();

        private StubContainer(String id, boolean autoStartup) {
            this.id = id;
            this.autoStartup = autoStartup;
        }

        @Override
        public String getId() {
            return id;
        }

        @Override
        public boolean isAutoStartup() {
            return autoStartup;
        }

        @Override
        public boolean isRunning() {
            return running.get();
        }

        @Override
        public void start() {
            if (running.compareAndSet(false, true)) {
                startCount.incrementAndGet();
            }
        }

        @Override
        public void stop(Duration timeout) {
            lastTimeout.set(timeout);
            if (running.compareAndSet(true, false)) {
                stopCount.incrementAndGet();
            }
        }
    }
}
