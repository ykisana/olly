package io.github.ykisana.olly.identity.security;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.ConsumptionProbe;
import io.github.ykisana.olly.OllyProperties;
import io.github.ykisana.olly.OllyProperties.LimitSettings;
import io.github.ykisana.olly.RateLimit;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.Anonymous;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ApiKeyPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ExternalPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ParticipantPrincipal;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import org.springframework.stereotype.Component;

/** Limits how many requests this instance takes from one address and from one caller. */
@Component
class RateLimits {
  /** Longer than an empty bucket takes to fill up, so forgetting one lets nobody in early. */
  private static final Duration IDLE = Duration.ofMinutes(1);

  private static final int MAX_BUCKETS = 100_000;
  private static final String REJECTED_METRIC = "olly.limits.rejected";

  private final LimitSettings limits;
  private final MeterRegistry meters;
  private final Cache<Object, Bucket> buckets =
      Caffeine.newBuilder().expireAfterAccess(IDLE).maximumSize(MAX_BUCKETS).build();

  RateLimits(OllyProperties olly, MeterRegistry meters) {
    this.limits = olly.limits();
    this.meters = meters;
  }

  /** Counts a request against its address, and returns the seconds to wait if it's too early. */
  long countAddress(String address) {
    return count("ip", network(address), limits.perIp());
  }

  /** Counts a request against its caller, and returns the seconds to wait if it's too early. */
  long countCaller(AuthenticatedPrincipal caller) {
    return switch (caller) {
      case Anonymous _ -> 0;
      case ParticipantPrincipal _ -> count("participant", caller, limits.perParticipant());
      case ApiKeyPrincipal _, ExternalPrincipal _ -> count("caller", caller, limits.perCaller());
    };
  }

  private long count(String limit, Object key, int perSecond) {
    ConsumptionProbe probe =
        buckets.get(key, _ -> RateLimit.bucket(perSecond)).tryConsumeAndReturnRemaining(1);
    if (probe.isConsumed()) {
      return 0;
    }
    Counter.builder(REJECTED_METRIC)
        .description("Requests refused because they were too many or asked for too much")
        .tag("limit", limit)
        .register(meters)
        .increment();
    return Duration.ofNanos(probe.getNanosToWaitForRefill()).plusSeconds(1).toSeconds();
  }

  /** The address, or for IPv6 its /64 network, because one device can use every address in it. */
  private static Object network(String address) {
    InetAddress parsed;
    try {
      parsed = InetAddress.ofLiteral(address);
    } catch (IllegalArgumentException e) {
      return address;
    }
    return parsed instanceof Inet6Address ? ByteBuffer.wrap(parsed.getAddress()).getLong() : parsed;
  }
}
