package io.github.ykisana.olly.voting.result;

import io.github.ykisana.olly.identity.TenantContext;
import io.github.ykisana.olly.voting.ingest.VoteWindows;
import io.github.ykisana.olly.voting.stage.Outcome;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

/** Saves and reads final results. */
@Service
public class ResultService {
  private static final TypeReference<Map<String, Long>> COUNTS = new TypeReference<>() {};
  private static final TypeReference<List<String>> WINNERS = new TypeReference<>() {};

  private final StoredResultRepository results;
  private final VoteWindows windows;
  private final TenantContext tenants;
  private final JsonMapper json;

  ResultService(
      StoredResultRepository results, VoteWindows windows, TenantContext tenants, JsonMapper json) {
    this.results = results;
    this.windows = windows;
    this.tenants = tenants;
    this.json = json;
  }

  /** Saves an interaction's final result. Each interaction has at most one. */
  public InteractionResult record(
      UUID interactionId, UUID tenantId, Map<String, Long> counts, Outcome outcome) {
    return toResult(
        results.save(
            StoredResult.of(
                interactionId,
                tenantId,
                json.writeValueAsString(counts),
                json.writeValueAsString(outcome.winners()))));
  }

  /**
   * Returns the final result of the current tenant's interaction, or empty if it isn't found or its
   * result isn't final yet.
   *
   * @throws ResultUnavailableException if the interaction will never have a result
   */
  public Optional<InteractionResult> find(UUID interactionId) {
    UUID tenantId = tenants.currentTenantId();
    Optional<InteractionResult> result =
        results.findByTenantIdAndInteractionId(tenantId, interactionId).map(this::toResult);
    if (result.isEmpty() && windows.isUnavailable(tenantId, interactionId)) {
      throw new ResultUnavailableException(interactionId);
    }
    return result;
  }

  private InteractionResult toResult(StoredResult stored) {
    return new InteractionResult(
        stored.getInteractionId(),
        json.readValue(stored.getCounts(), COUNTS),
        json.readValue(stored.getWinners(), WINNERS),
        stored.getCreatedAt());
  }
}
