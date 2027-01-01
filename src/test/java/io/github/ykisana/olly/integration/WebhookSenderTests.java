package io.github.ykisana.olly.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.sun.net.httpserver.HttpServer;
import io.github.ykisana.olly.integration.WebhookUrlValidator.AddressResolver;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 5, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WebhookSenderTests {
  private static final byte[] BODY = "{}".getBytes();
  private static final AddressResolver LOOPBACK =
      host -> new InetAddress[] {InetAddress.getLoopbackAddress()};

  /** Request targets as the receiver saw them. */
  private final List<String> received = new CopyOnWriteArrayList<>();

  private final CountDownLatch disconnected = new CountDownLatch(1);
  private HttpServer receiver;
  private WebhookSender sender;

  @BeforeEach
  void startReceiver() throws IOException {
    receiver = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    receiver.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    receiver.createContext(
        "/hook",
        exchange -> {
          received.add(exchange.getRequestURI().toString());
          exchange.sendResponseHeaders(204, -1);
          exchange.close();
        });
    receiver.createContext(
        "/endless",
        exchange -> {
          exchange.sendResponseHeaders(200, 0);
          try {
            while (true) {
              exchange.getResponseBody().write(new byte[8192]);
            }
          } catch (IOException e) {
            disconnected.countDown();
          }
        });
    receiver.start();
  }

  @AfterEach
  void stop() throws IOException {
    receiver.stop(0);
    sender.close();
  }

  @Test
  void refusesAHostWhoseAddressBecomesPrivateAfterItWasChecked() {
    AtomicInteger lookups = new AtomicInteger();
    sender =
        sender(
            false,
            host ->
                lookups.getAndIncrement() == 0
                    ? new InetAddress[] {InetAddress.getByName("93.184.216.34")}
                    : LOOPBACK.resolve(host));

    assertThatThrownBy(() -> post("https", "hooks.example.test", "/hook"))
        .isInstanceOf(InvalidWebhookUrlException.class);
    assertThat(received).isEmpty();
  }

  @Test
  void sendsInternationalizedUrlsInEncodedForm() throws IOException {
    sender =
        sender(
            true,
            host -> {
              if (!host.equals("xn--bcher-kva.example")) {
                throw new UnknownHostException(host);
              }
              return LOOPBACK.resolve(host);
            });

    assertThat(post("http", "xn--bcher-kva.example", "/hook/東京?q=東京")).isEqualTo(204);
    assertThat(received).containsExactly("/hook/%E6%9D%B1%E4%BA%AC?q=%E6%9D%B1%E4%BA%AC");
  }

  @Test
  void disconnectsFromAReceiverThatNeverFinishesItsResponse() throws InterruptedException {
    sender = sender(true, LOOPBACK);

    assertThatThrownBy(() -> post("http", "hooks.example.test", "/endless"))
        .isInstanceOf(SocketTimeoutException.class);
    assertThat(disconnected.await(2, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void doesNotConnectWhenTheHostIsResolvedTooLate() {
    CountDownLatch resolved = new CountDownLatch(1);
    sender =
        sender(
            true,
            host -> {
              awaitUninterruptibly(resolved);
              return LOOPBACK.resolve(host);
            });

    assertThatThrownBy(() -> post("http", "hooks.example.test", "/hook"))
        .isInstanceOf(SocketTimeoutException.class);
    resolved.countDown();

    await().during(Duration.ofMillis(300)).until(received::isEmpty);
  }

  private static WebhookSender sender(boolean allowPrivateUrls, AddressResolver resolver) {
    return new WebhookSender(
        new WebhookUrlValidator(allowPrivateUrls, resolver), Duration.ofMillis(500));
  }

  private int post(String scheme, String host, String path) throws IOException {
    return sender.post(
        scheme + "://" + host + ":" + receiver.getAddress().getPort() + path, Map.of(), BODY);
  }

  /** Waits like a system DNS lookup, which ignores interruption. */
  private static void awaitUninterruptibly(CountDownLatch latch) {
    boolean interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
