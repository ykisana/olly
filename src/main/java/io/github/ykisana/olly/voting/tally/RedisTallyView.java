package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.RedisCalls;
import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;

/**
 * {@link TallyView} adapter backed by Redis / Valkey. Uses an atomic Lua script so snapshots with a
 * lower or equal sequence number never overwrite newer counts across concurrent writers.
 */
final class RedisTallyView implements TallyView, AutoCloseable {
  private static final String PUT_IF_NEWER_SCRIPT =
      """
      local current = redis.call('HGET', KEYS[1], 'seq')
      if current == false or tonumber(ARGV[1]) > tonumber(current) then
        redis.call('HSET', KEYS[1], 'seq', ARGV[1], 'snapshot', ARGV[2])
        return true
      end
      return ARGV[1] == current
      """;

  private final String keyPrefix;
  private final StatefulRedisConnection<String, String> connection;
  private final JsonMapper json;

  RedisTallyView(RedisClient client, String keyPrefix, JsonMapper json) {
    this.keyPrefix = keyPrefix + ":tally:";
    this.connection = client.connect();
    this.json = json;
  }

  @Override
  public boolean put(TallySnapshot snapshot) {
    String key = key(snapshot.interactionId());
    String payload = json.writeValueAsString(snapshot);
    return RedisCalls.call(
        () ->
            connection
                .sync()
                .eval(
                    PUT_IF_NEWER_SCRIPT,
                    ScriptOutputType.BOOLEAN,
                    new String[] {key},
                    Long.toString(snapshot.seq()),
                    payload),
        "store the tally of " + snapshot.interactionId());
  }

  @Override
  public Optional<TallySnapshot> latest(UUID interactionId) {
    String payload =
        RedisCalls.call(
            () -> connection.sync().hget(key(interactionId), "snapshot"),
            "read the tally of " + interactionId);
    if (payload == null) {
      return Optional.empty();
    }
    return Optional.of(json.readValue(payload, TallySnapshot.class));
  }

  private String key(UUID interactionId) {
    return keyPrefix + interactionId;
  }

  @Override
  public void close() {
    connection.close();
  }
}
