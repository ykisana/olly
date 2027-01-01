package io.github.ykisana.olly.identity.web;

import io.github.ykisana.olly.identity.IssuedWsTicket;
import java.time.Instant;
import java.util.UUID;

record WsTicketResponse(String ticket, UUID roomId, Instant expiresAt) {
  static WsTicketResponse from(IssuedWsTicket issued) {
    return new WsTicketResponse(issued.ticket(), issued.roomId(), issued.expiresAt());
  }
}
