package io.github.ykisana.olly.identity.web;

import jakarta.validation.constraints.NotNull;
import java.util.UUID;

record WsTicketRequest(@NotNull UUID roomId, String roomToken) {}
