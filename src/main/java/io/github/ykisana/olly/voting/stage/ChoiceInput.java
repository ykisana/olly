package io.github.ykisana.olly.voting.stage;

import io.github.ykisana.olly.voting.ingest.InvalidVoteException;
import java.util.Set;

/** Accepts one of the interaction's choices, as given. */
final class ChoiceInput implements InputType {
  @Override
  public String accept(String input, Set<String> choices) {
    if (!choices.contains(input)) {
      throw new InvalidVoteException("Choice '" + input + "' isn't one of the offered choices.");
    }
    return input;
  }
}
