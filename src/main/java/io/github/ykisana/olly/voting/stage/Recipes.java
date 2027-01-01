package io.github.ykisana.olly.voting.stage;

import io.github.ykisana.olly.session.InteractionKind;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

/** Every registered {@link Recipe}, by kind. */
@Component
public class Recipes {
  private final Map<InteractionKind, Recipe> byKind;

  Recipes(List<Recipe> recipes) {
    this.byKind =
        recipes.stream()
            .collect(
                Collectors.toUnmodifiableMap(
                    Recipe::kind,
                    Function.identity(),
                    (first, second) -> {
                      throw new IllegalStateException(
                          "Two recipes registered for interaction kind '" + first.kind() + "'.");
                    }));
  }

  public Optional<Recipe> find(InteractionKind kind) {
    return Optional.ofNullable(byKind.get(kind));
  }

  /**
   * @throws IllegalStateException if the kind has no recipe
   */
  public Recipe require(InteractionKind kind) {
    return find(kind)
        .orElseThrow(
            () -> new IllegalStateException("No recipe for interaction kind '" + kind + "'."));
  }
}
