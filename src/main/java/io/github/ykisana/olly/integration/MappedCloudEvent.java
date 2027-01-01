package io.github.ykisana.olly.integration;

import java.util.UUID;

/** A CloudEvent paired with the owning tenant id for tenant-scoped dispatch. */
public record MappedCloudEvent(UUID tenantId, CloudEvent event) {}
