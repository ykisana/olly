package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.OllyProperties;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.util.matcher.InetAddressMatcher;
import org.springframework.security.util.matcher.InetAddressMatchers;
import org.springframework.stereotype.Component;

/**
 * Validates outbound webhook URLs against SSRF targets both at registration time and immediately
 * before dispatch. Requires {@code https://} and globally routable IPv4/IPv6 addresses unless
 * {@code olly.integration.allow-private-webhook-urls=true}.
 */
@Component
public class WebhookUrlValidator {
  static final int MAX_URL_LENGTH = 2048;

  /**
   * What isn't globally reachable, as IANA's registries of special-purpose addresses say, and
   * multicast. All global IPv6 addresses are in 2000::/3.
   */
  private static final List<InetAddressMatcher> BLOCKED =
      Stream.of(
              "0.0.0.0/8",
              "10.0.0.0/8",
              "100.64.0.0/10",
              "127.0.0.0/8",
              "169.254.0.0/16",
              "172.16.0.0/12",
              "192.0.0.0/24",
              "192.0.2.0/24",
              "192.88.99.0/24",
              "192.168.0.0/16",
              "198.18.0.0/15",
              "198.51.100.0/24",
              "203.0.113.0/24",
              "224.0.0.0/3",
              "::/3",
              "2001::/23",
              "2001:db8::/32",
              "2002::/16",
              "3fff::/20",
              "4000::/2",
              "8000::/1")
          .map(InetAddressMatchers::fromIpAddress)
          .toList();

  /** Where a network with only IPv6 finds the rest of the internet: the last 32 bits are IPv4. */
  private static final InetAddressMatcher NAT64 = InetAddressMatchers.fromIpAddress("64:ff9b::/96");

  private final boolean allowPrivateUrls;
  private final AddressResolver resolver;

  @Autowired
  WebhookUrlValidator(OllyProperties olly) {
    this(olly.integration().allowPrivateWebhookUrls(), InetAddress::getAllByName);
  }

  WebhookUrlValidator(boolean allowPrivateUrls, AddressResolver resolver) {
    this.allowPrivateUrls = allowPrivateUrls;
    this.resolver = resolver;
  }

  /**
   * Validates and normalizes {@code rawUrl}, throwing {@link InvalidWebhookUrlException} if unsafe.
   */
  public URI validate(String rawUrl) {
    if (rawUrl == null || rawUrl.isBlank()) {
      throw new InvalidWebhookUrlException("Webhook URL must not be blank.");
    }
    String trimmed = rawUrl.strip();
    if (trimmed.length() > MAX_URL_LENGTH) {
      throw new InvalidWebhookUrlException(
          "Webhook URL must be at most " + MAX_URL_LENGTH + " characters.");
    }
    URI uri;
    try {
      uri = URI.create(trimmed);
    } catch (IllegalArgumentException e) {
      throw new InvalidWebhookUrlException("Webhook URL is not a valid URI.");
    }

    String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
    if (allowPrivateUrls) {
      if (!"https".equals(scheme) && !"http".equals(scheme)) {
        throw new InvalidWebhookUrlException("Webhook URL must use https or http.");
      }
    } else if (!"https".equals(scheme)) {
      throw new InvalidWebhookUrlException("Webhook URL must use https.");
    }

    if (uri.getRawUserInfo() != null) {
      throw new InvalidWebhookUrlException("Webhook URL must not contain credentials.");
    }

    String host = uri.getHost();
    if (host == null || host.isBlank()) {
      throw new InvalidWebhookUrlException("Webhook URL must include a host.");
    }
    if (uri.getPort() != -1 && (uri.getPort() < 1 || uri.getPort() > 65535)) {
      throw new InvalidWebhookUrlException("Webhook URL port is out of range.");
    }

    if (!allowPrivateUrls) {
      String lowerHost = host.toLowerCase(Locale.ROOT);
      if (lowerHost.equals("localhost")
          || lowerHost.endsWith(".localhost")
          || lowerHost.endsWith(".local")
          || lowerHost.endsWith(".internal")) {
        throw new InvalidWebhookUrlException("Webhook URL host '" + host + "' is not allowed.");
      }

      try {
        resolve(host);
      } catch (UnknownHostException e) {
        throw new InvalidWebhookUrlException("Webhook host '" + host + "' could not be resolved.");
      }
    }
    return uri;
  }

  /**
   * Resolves {@code host}, throwing {@link InvalidWebhookUrlException} if a webhook must not
   * connect to one of its addresses. Connecting only to the returned addresses leaves no gap for a
   * changed DNS answer.
   */
  InetAddress[] resolve(String host) throws UnknownHostException {
    InetAddress[] addresses = resolver.resolve(host);
    if (addresses == null || addresses.length == 0) {
      throw new UnknownHostException(host);
    }
    if (!allowPrivateUrls
        && Arrays.stream(addresses).anyMatch(WebhookUrlValidator::isBlockedAddress)) {
      throw new InvalidWebhookUrlException(
          "Webhook URL resolves to a private or reserved network address.");
    }
    return addresses;
  }

  private static boolean isBlockedAddress(InetAddress address) {
    InetAddress target = NAT64.matches(address) ? embeddedIpv4(address) : address;
    return BLOCKED.stream().anyMatch(range -> range.matches(target));
  }

  private static InetAddress embeddedIpv4(InetAddress address) {
    try {
      return InetAddress.getByAddress(Arrays.copyOfRange(address.getAddress(), 12, 16));
    } catch (UnknownHostException e) {
      throw new IllegalStateException(e);
    }
  }

  @FunctionalInterface
  interface AddressResolver {
    InetAddress[] resolve(String host) throws UnknownHostException;
  }
}
