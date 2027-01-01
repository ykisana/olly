package io.github.ykisana.olly.session;

import io.github.ykisana.olly.TestcontainersConfiguration;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresInteractionServiceTests extends AbstractInteractionServiceTests {}
