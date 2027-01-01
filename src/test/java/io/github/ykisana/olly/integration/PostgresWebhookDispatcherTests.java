package io.github.ykisana.olly.integration;

import io.github.ykisana.olly.TestcontainersConfiguration;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresWebhookDispatcherTests extends AbstractWebhookDispatcherTests {}
