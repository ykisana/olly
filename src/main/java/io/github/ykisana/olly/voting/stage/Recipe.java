package io.github.ykisana.olly.voting.stage;

import io.github.ykisana.olly.session.InteractionKind;

/** The stages one interaction kind is built from. Register one bean per kind. */
public record Recipe(
    InteractionKind kind,
    InputType input,
    Aggregator aggregator,
    Resolver resolver,
    Scorer scorer) {}
