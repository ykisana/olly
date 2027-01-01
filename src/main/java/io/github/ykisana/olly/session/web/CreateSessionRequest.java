package io.github.ykisana.olly.session.web;

import jakarta.validation.constraints.NotBlank;

record CreateSessionRequest(@NotBlank String kind) {}
