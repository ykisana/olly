package io.github.ykisana.olly.session.web;

import io.github.ykisana.olly.session.SessionType;

record SessionKindResponse(String id, String displayName) {

  static SessionKindResponse from(SessionType type) {
    return new SessionKindResponse(type.kind().id(), type.displayName());
  }
}
