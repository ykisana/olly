package io.github.ykisana.olly.session.web;

import io.github.ykisana.olly.session.InteractionType;

record InteractionKindResponse(String id, String displayName) {

  static InteractionKindResponse from(InteractionType type) {
    return new InteractionKindResponse(type.kind().id(), type.displayName());
  }
}
