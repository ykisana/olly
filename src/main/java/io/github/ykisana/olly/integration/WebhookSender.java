package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.IDN;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Posts webhook requests, connecting only to addresses that {@link WebhookUrlValidator} resolved
 * and allowed. The JDK client can't do this: it resolves the host again when it connects.
 */
@ConditionalOnRole(Role.CORE)
@Component
class WebhookSender {
  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
  static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(10);

  private final WebhookUrlValidator urlValidator;
  private final Duration timeout;
  private final CloseableHttpClient client;
  private final ExecutorService exchanges = Executors.newVirtualThreadPerTaskExecutor();

  @Autowired
  WebhookSender(WebhookUrlValidator urlValidator) {
    this(urlValidator, REQUEST_TIMEOUT);
  }

  WebhookSender(WebhookUrlValidator urlValidator, Duration timeout) {
    this.urlValidator = urlValidator;
    this.timeout = timeout;
    this.client =
        HttpClients.custom()
            .setConnectionManager(
                PoolingHttpClientConnectionManagerBuilder.create()
                    .setDnsResolver(new ValidatingDnsResolver(urlValidator))
                    // The dispatcher limits requests; waiting here would use up their timeout.
                    .setMaxConnTotal(WebhookDispatcher.MAX_SENDS)
                    .setMaxConnPerRoute(WebhookDispatcher.MAX_SENDS)
                    .setDefaultConnectionConfig(
                        ConnectionConfig.custom()
                            .setConnectTimeout(CONNECT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                            .build())
                    .build())
            .disableRedirectHandling()
            .disableAutomaticRetries()
            .disableCookieManagement()
            .disableContentCompression()
            .build();
  }

  /**
   * Posts {@code body} and returns the response status.
   *
   * @throws InvalidWebhookUrlException if the URL, or an address it resolves to, isn't allowed
   * @throws SocketTimeoutException if the whole exchange, including DNS, takes too long
   */
  int post(String url, Map<String, String> headers, byte[] body) throws IOException {
    HttpPost request = new HttpPost("/");
    headers.forEach(request::setHeader);
    request.setEntity(new ByteArrayEntity(body, ContentType.parse(CloudEvent.MEDIA_TYPE)));
    Future<Integer> exchange =
        exchanges.submit(() -> {
          request.setUri(URI.create(urlValidator.validate(url).toASCIIString()));
          return client.execute(request, ClassicHttpResponse::getCode);
        });
    try {
      return exchange.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      throw new SocketTimeoutException(
          "Receiver did not respond within " + timeout.toSeconds() + "s");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException("Delivery interrupted");
    } catch (ExecutionException e) {
      switch (e.getCause()) {
        case IOException cause -> throw cause;
        case RuntimeException cause -> throw cause;
        case Error cause -> throw cause;
        default -> throw new IOException(e.getCause());
      }
    } finally {
      // Interrupts a blocked exchange, then drops a connection that is still receiving data.
      exchange.cancel(true);
      request.cancel();
    }
  }

  @PreDestroy
  void close() throws IOException {
    exchanges.shutdownNow();
    client.close();
  }

  private record ValidatingDnsResolver(WebhookUrlValidator urlValidator) implements DnsResolver {
    @Override
    public InetAddress[] resolve(String host) throws UnknownHostException {
      // The client passes internationalized names in Unicode form.
      return urlValidator.resolve(IDN.toASCII(host));
    }

    @Override
    public String resolveCanonicalHostname(String host) {
      return host;
    }
  }
}
