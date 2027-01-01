package io.github.ykisana.olly.identity.web;

import jakarta.validation.constraints.NotBlank;

record CreateApiKeyRequest(@NotBlank String name) {}
