package io.github.ykisana.olly.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.identity.Tenant;
import io.github.ykisana.olly.identity.TenantScope;
import io.github.ykisana.olly.identity.TenantService;
import io.github.ykisana.olly.session.InteractionKind;
import io.github.ykisana.olly.session.InteractionService;
import io.github.ykisana.olly.session.Session;
import io.github.ykisana.olly.session.SessionKind;
import io.github.ykisana.olly.session.SessionService;
import io.github.ykisana.olly.voting.ingest.VoteLog;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@SpringBootTest
abstract class AbstractWebhookServiceTests {
  private static final String PUBLIC_URL = "https://93.184.216.34/hooks/olly";
  private static final String PUBLIC_URL_2 = "https://93.184.216.34/hooks/olly-v2";

  @Autowired WebhookService webhooks;
  @Autowired WebhookRepository repository;
  @Autowired TenantService tenants;
  @Autowired SessionService sessions;
  @Autowired InteractionService interactions;
  @Autowired JsonMapper json;
  @MockitoSpyBean VoteLog voteLog;
  @Autowired TransactionTemplate transactions;

  @Test
  void createsListsUpdatesDeletesAndIsolatesWebhooksAcrossTenants() {
    Tenant tenantA = tenants.create("wh-a-" + shortId(), "Webhook Tenant A");
    Tenant tenantB = tenants.create("wh-b-" + shortId(), "Webhook Tenant B");

    UUID webhookAId;
    try (var _ = TenantScope.bind(tenantA.getId())) {
      CreatedWebhook created =
          webhooks.create(
              PUBLIC_URL,
              "Primary sink",
              List.of(
                  CloudEventTypes.SESSION_CLOSED,
                  CloudEventTypes.SESSION_CREATED,
                  CloudEventTypes.SESSION_CREATED));
      assertThat(created.signingSecret()).startsWith(WebhookSigner.SECRET_PREFIX);
      assertThat(created.webhook().id().version()).isEqualTo(7);
      assertThat(created.webhook().eventTypes())
          .containsExactly(CloudEventTypes.SESSION_CLOSED, CloudEventTypes.SESSION_CREATED);
      assertThat(created.webhook().enabled()).isTrue();
      webhookAId = created.webhook().id();

      WebhookSummary updated =
          webhooks.update(
              webhookAId, PUBLIC_URL_2, "Updated sink", List.of(CloudEventTypes.WILDCARD), false);
      assertThat(updated.url()).isEqualTo(PUBLIC_URL_2);
      assertThat(updated.description()).isEqualTo("Updated sink");
      assertThat(updated.eventTypes()).containsExactly("*");
      assertThat(updated.enabled()).isFalse();

      // Tenant B cannot view, list, update or delete Tenant A's webhook.
      try (var _ = TenantScope.bind(tenantB.getId())) {
        assertThat(webhooks.find(webhookAId)).isEmpty();
        assertThat(webhooks.list(PageRequest.of(null, null)).items()).isEmpty();
        assertThatThrownBy(() -> webhooks.update(webhookAId, null, "hacked", null, true))
            .isInstanceOf(WebhookNotFoundException.class);
        assertThatThrownBy(() -> webhooks.delete(webhookAId))
            .isInstanceOf(WebhookNotFoundException.class);
      }

      webhooks.delete(webhookAId);
      assertThat(webhooks.find(webhookAId)).isEmpty();
    }
  }

  @Test
  void pagesThroughWebhooksOldestFirst() {
    Tenant tenant = tenants.create("wh-page-" + shortId(), "Webhook Tenant");
    try (var _ = TenantScope.bind(tenant.getId())) {
      for (String description : List.of("first", "second", "third", "fourth")) {
        webhooks.create(PUBLIC_URL, description, List.of(CloudEventTypes.WILDCARD));
      }

      Page<WebhookSummary> page = webhooks.list(PageRequest.of(null, 2));
      Page<WebhookSummary> last = webhooks.list(PageRequest.of(page.nextCursor(), 2));

      assertThat(page.items())
          .extracting(WebhookSummary::description)
          .containsExactly("first", "second");
      assertThat(last.items())
          .extracting(WebhookSummary::description)
          .containsExactly("third", "fourth");
      assertThat(last.nextCursor()).isNull();
    }
  }

  @Test
  void pagesThroughDeliveriesNewestFirst() {
    Tenant tenant = tenants.create("wh-hist-" + shortId(), "Webhook Tenant");
    try (var _ = TenantScope.bind(tenant.getId())) {
      UUID webhook =
          webhooks.create(PUBLIC_URL, "Sink", List.of(CloudEventTypes.WILDCARD)).webhook().id();
      UUID session = sessions.create(SessionKind.POLL).getId();
      UUID poll = createPoll(session);
      interactions.open(poll);
      sessions.close(session);

      Page<WebhookDeliverySummary> page = webhooks.listDeliveries(webhook, PageRequest.of(null, 2));
      Page<WebhookDeliverySummary> last =
          webhooks.listDeliveries(webhook, PageRequest.of(page.nextCursor(), 2));

      assertThat(page.items())
          .extracting(WebhookDeliverySummary::eventType)
          .containsExactly(CloudEventTypes.SESSION_CLOSED, CloudEventTypes.INTERACTION_OPENED);
      assertThat(last.items())
          .extracting(WebhookDeliverySummary::eventType)
          .containsExactly(CloudEventTypes.SESSION_CREATED);
      assertThat(last.nextCursor()).isNull();
    }
  }

  @Test
  void queuesADeliveryInTheTransactionOfItsEvent() {
    Tenant tenant = tenants.create("wh-tx-" + shortId(), "Webhook Tenant");
    try (var _ = TenantScope.bind(tenant.getId())) {
      UUID webhook =
          webhooks.create(PUBLIC_URL, "Sink", List.of(CloudEventTypes.WILDCARD)).webhook().id();

      transactions.executeWithoutResult(transaction -> {
        sessions.create(SessionKind.POLL);
        assertThat(webhooks.listDeliveries(webhook, PageRequest.of(null, null)).items())
            .extracting(WebhookDeliverySummary::eventType)
            .containsExactly(CloudEventTypes.SESSION_CREATED);
        transaction.setRollbackOnly();
      });

      assertThat(webhooks.listDeliveries(webhook, PageRequest.of(null, null)).items()).isEmpty();
    }
  }

  @Test
  void eventsDoNotFailWhileAWebhookIsBeingDeleted() throws Exception {
    Tenant tenant = tenants.create("wh-del-" + shortId(), "Webhook Tenant");
    try (var _ = TenantScope.bind(tenant.getId());
        ExecutorService other = Executors.newSingleThreadExecutor()) {
      UUID webhook =
          webhooks.create(PUBLIC_URL, "Sink", List.of(CloudEventTypes.WILDCARD)).webhook().id();

      Future<Session> created =
          transactions.execute(_ -> {
            webhooks.delete(webhook);
            Future<Session> creating =
                other.submit(() -> {
                  try (var _ = TenantScope.bind(tenant.getId())) {
                    return sessions.create(SessionKind.POLL);
                  }
                });
            assertThat(creating).failsWithin(Duration.ofMillis(500));
            return creating;
          });

      assertThat(created).succeedsWithin(Duration.ofSeconds(5));
    }
  }

  @Test
  void aWebhookCanBeCorrectedWhileADeliveryFails() {
    whileADeliveryFails(webhook ->
        assertThat(webhooks.update(webhook, PUBLIC_URL_2, null, null, null).url())
            .isEqualTo(PUBLIC_URL_2));
  }

  @Test
  void aWebhookCanBeDeletedWhileADeliveryFails() {
    whileADeliveryFails(webhook -> {
      webhooks.delete(webhook);
      assertThat(webhooks.find(webhook)).isEmpty();
    });
  }

  /** Runs the change after a failed delivery was counted, but before that's committed. */
  private void whileADeliveryFails(Consumer<UUID> change) {
    Tenant tenant = tenants.create("wh-fail-" + shortId(), "Webhook Tenant");
    try (var _ = TenantScope.bind(tenant.getId());
        ExecutorService other = Executors.newSingleThreadExecutor()) {
      UUID id =
          webhooks.create(PUBLIC_URL, "Sink", List.of(CloudEventTypes.WILDCARD)).webhook().id();

      Future<?> changed =
          transactions.execute(_ -> {
            Webhook webhook = repository.lockById(id).orElseThrow();
            webhook.recordFailure(5, null);
            repository.save(webhook);
            Future<?> changing =
                other.submit(() -> {
                  try (var _ = TenantScope.bind(tenant.getId())) {
                    change.accept(id);
                  }
                });
            assertThat(changing).failsWithin(Duration.ofMillis(500));
            return changing;
          });

      assertThat(changed).succeedsWithin(Duration.ofSeconds(5));
    }
  }

  @Test
  void webhooksStayFreeWhileAnOpeningInteractionWaitsForTheVoteLog() {
    Tenant tenant = tenants.create("wh-open-" + shortId(), "Webhook Tenant");
    try (var _ = TenantScope.bind(tenant.getId());
        ExecutorService other = Executors.newSingleThreadExecutor()) {
      UUID webhook =
          webhooks
              .create(PUBLIC_URL, "Sink", List.of(CloudEventTypes.INTERACTION_OPENED))
              .webhook()
              .id();
      UUID poll = createPoll(sessions.create(SessionKind.POLL).getId());
      doAnswer(
              opening -> {
                Future<?> deleted =
                    other.submit(() -> {
                      try (var _ = TenantScope.bind(tenant.getId())) {
                        webhooks.delete(webhook);
                      }
                    });
                assertThat(deleted).succeedsWithin(Duration.ofSeconds(5));
                return opening.callRealMethod();
              })
          .when(voteLog)
          .open(any());

      interactions.open(poll);

      assertThat(webhooks.find(webhook)).isEmpty();
    }
  }

  @Test
  void rejectsPrivateUrlsNonHttpsAndUnsupportedEventTypes() {
    assertThatThrownBy(() ->
            webhooks.create(
                "https://127.0.0.1/hook", "loopback", List.of(CloudEventTypes.WILDCARD)))
        .isInstanceOf(InvalidWebhookUrlException.class);
    assertThatThrownBy(() ->
            webhooks.create(
                "https://169.254.169.254/latest/meta-data",
                "metadata",
                List.of(CloudEventTypes.WILDCARD)))
        .isInstanceOf(InvalidWebhookUrlException.class);
    assertThatThrownBy(() ->
            webhooks.create(
                "http://93.184.216.34/hook", "plain http", List.of(CloudEventTypes.WILDCARD)))
        .isInstanceOf(InvalidWebhookUrlException.class);
    assertThatThrownBy(
            () -> webhooks.create(PUBLIC_URL, "bad event", List.of("io.github.olly.unknown.v1")))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private UUID createPoll(UUID session) {
    return interactions
        .create(
            session,
            InteractionKind.POLL,
            json.valueToTree(
                Map.of("question", "Tea or coffee?", "options", List.of("Tea", "Coffee"))))
        .getId();
  }

  private static String shortId() {
    return UUID.randomUUID().toString().substring(0, 8);
  }
}
