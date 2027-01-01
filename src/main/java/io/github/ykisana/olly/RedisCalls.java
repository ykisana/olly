package io.github.ykisana.olly;

import io.lettuce.core.RedisBusyException;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisCommandInterruptedException;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisLoadingException;
import io.lettuce.core.RedisReadOnlyException;
import java.util.function.Supplier;

/** Runs Redis commands, telling failures that may pass from ones that won't. */
public final class RedisCalls {
  private RedisCalls() {}

  /**
   * @param action what the command does, such as "read tally 1"
   * @throws DependencyUnavailableException if the command failed but may work soon
   */
  public static <T> T call(Supplier<T> command, String action) {
    try {
      return command.get();
    } catch (RedisLoadingException | RedisBusyException | RedisReadOnlyException e) {
      throw unavailable(action, e);
    } catch (RedisCommandExecutionException | RedisCommandInterruptedException e) {
      throw e;
    } catch (RedisException e) {
      throw unavailable(action, e);
    }
  }

  private static DependencyUnavailableException unavailable(String action, RedisException e) {
    return new DependencyUnavailableException("Couldn't " + action, e);
  }
}
