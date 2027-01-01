package io.github.ykisana.olly.identity.security;

import io.github.ykisana.olly.DependencyUnavailableException;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.Anonymous;
import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.identity.TenantScope;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.servlet.HandlerExceptionResolver;

/**
 * Authenticates requests from verified headers ({@code Authorization: Bearer} or {@code X-Api-Key})
 * and binds {@link TenantScope} strictly from the verified credential. Never reads client-supplied
 * tenant headers or query-string credentials, and never falls back to anonymous when a credential
 * was supplied and rejected.
 *
 * <p>Refuses callers that send too many requests: by address before a credential costs a database
 * lookup, and by who they are after that.
 */
final class OllyAuthenticationFilter extends OncePerRequestFilter {
  private static final Logger logger = LoggerFactory.getLogger(OllyAuthenticationFilter.class);

  static final String API_KEY_HEADER = "X-Api-Key";
  static final String AUTH_METRIC = "olly.auth.requests";
  static final String BEARER_PREFIX = "Bearer ";
  private static final String FORWARDED_FOR = "X-Forwarded-For";
  private static final Set<String> PROBES =
      Set.of("/actuator/health/liveness", "/actuator/health/readiness");

  private final boolean anonymousEnabled;
  private final Credentials credentials;
  private final SecurityProblemWriter problems;
  private final HandlerExceptionResolver errors;
  private final MeterRegistry meters;
  private final RateLimits limits;
  private final AtomicBoolean warned = new AtomicBoolean();

  OllyAuthenticationFilter(
      boolean anonymousEnabled,
      Credentials credentials,
      SecurityProblemWriter problems,
      HandlerExceptionResolver errors,
      MeterRegistry meters,
      RateLimits limits) {
    this.anonymousEnabled = anonymousEnabled;
    this.credentials = credentials;
    this.problems = problems;
    this.errors = errors;
    this.meters = meters;
    this.limits = limits;
  }

  @Override
  protected void doFilterInternal(
      HttpServletRequest request, HttpServletResponse response, FilterChain chain)
      throws ServletException, IOException {
    String authorization = request.getHeader(HttpHeaders.AUTHORIZATION);
    String apiKeyHeader = request.getHeader(API_KEY_HEADER);

    // The platform's own probes must not fail because others send too much.
    boolean probe =
        authorization == null
            && apiKeyHeader == null
            && request.getMethod().equals("GET")
            && PROBES.contains(request.getRequestURI());
    if (!probe) {
      warnAboutUnusedAddress(request);
      long wait = limits.countAddress(request.getRemoteAddr());
      if (wait > 0) {
        tooManyRequests(request, response, wait);
        return;
      }
    }

    if (authorization != null && apiKeyHeader != null) {
      unauthorized(
          request, response, "header", "Provide either Authorization or X-Api-Key, not both");
      return;
    }

    AuthenticatedPrincipal principal;
    if (apiKeyHeader != null || authorization != null) {
      Optional<AuthenticatedPrincipal> resolved;
      try {
        resolved =
            apiKeyHeader != null
                ? authenticateApiKey(apiKeyHeader, request, response)
                : authenticateBearer(authorization, request, response);
      } catch (DependencyUnavailableException e) {
        errors.resolveException(request, response, null, e);
        return;
      }
      if (resolved.isEmpty()) {
        return;
      }
      principal = resolved.get();
    } else if (anonymousEnabled) {
      principal = new Anonymous(TenantContext.DEFAULT_TENANT_ID);
    } else {
      chain.doFilter(request, response);
      return;
    }

    recordMetric(principal.method(), "authenticated");
    long wait = limits.countCaller(principal);
    if (wait > 0) {
      tooManyRequests(request, response, wait);
      return;
    }
    SecurityContextHolder.getContext()
        .setAuthentication(OllyAuthenticationToken.forPrincipal(principal));
    try (TenantScope.Handle _ = TenantScope.bind(principal.tenantId())) {
      chain.doFilter(request, response);
    }
  }

  private Optional<AuthenticatedPrincipal> authenticateApiKey(
      String rawKey, HttpServletRequest request, HttpServletResponse response) throws IOException {
    if (!credentials.apiKeysEnabled()) {
      unauthorized(request, response, "api-key", "API key authentication is disabled");
      return Optional.empty();
    }
    Optional<AuthenticatedPrincipal> resolved =
        Credentials.isApiKey(rawKey) ? credentials.verify(rawKey) : Optional.empty();
    if (resolved.isEmpty()) {
      unauthorized(request, response, "api-key", "Invalid or revoked API key");
    }
    return resolved;
  }

  private Optional<AuthenticatedPrincipal> authenticateBearer(
      String authorization, HttpServletRequest request, HttpServletResponse response)
      throws IOException {
    if (!authorization.regionMatches(true, 0, BEARER_PREFIX, 0, BEARER_PREFIX.length())) {
      unauthorized(
          request, response, "header", "Unsupported Authorization scheme; expected Bearer");
      return Optional.empty();
    }
    String token = authorization.substring(BEARER_PREFIX.length()).strip();
    if (token.isEmpty()) {
      unauthorized(request, response, "bearer", "Missing Bearer token");
      return Optional.empty();
    }
    if (Credentials.isApiKey(token)) {
      return authenticateApiKey(token, request, response);
    }
    Optional<AuthenticatedPrincipal> resolved = credentials.verify(token);
    if (resolved.isEmpty()) {
      unauthorized(request, response, "bearer", "Invalid or expired Bearer token");
    }
    return resolved;
  }

  private void warnAboutUnusedAddress(HttpServletRequest request) {
    if (request.getHeader(FORWARDED_FOR) != null && !warned.getAndSet(true)) {
      logger.warn(
          "Not using the {} header of a request from {}. If that is your proxy, everyone behind it"
              + " shares one rate limit: set server.request.header.forwarded.strategy=web-server,"
              + " and server.tomcat.remoteip.internal-proxies if its address is public.",
          FORWARDED_FOR,
          request.getRemoteAddr());
    }
  }

  private void tooManyRequests(
      HttpServletRequest request, HttpServletResponse response, long retryAfterSeconds)
      throws IOException {
    response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(retryAfterSeconds));
    problems.write(
        request,
        response,
        HttpStatus.TOO_MANY_REQUESTS,
        "Too many requests",
        "Requests are coming too fast. Try again in a moment.");
  }

  private void unauthorized(
      HttpServletRequest request, HttpServletResponse response, String method, String detail)
      throws IOException {
    recordMetric(method, "rejected");
    problems.write(request, response, HttpStatus.UNAUTHORIZED, "Unauthorized", detail);
  }

  private void recordMetric(String method, String outcome) {
    Counter.builder(AUTH_METRIC)
        .description("HTTP authentication decisions")
        .tag("method", method)
        .tag("outcome", outcome)
        .register(meters)
        .increment();
  }
}
