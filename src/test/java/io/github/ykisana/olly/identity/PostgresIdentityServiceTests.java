package io.github.ykisana.olly.identity;

import io.github.ykisana.olly.TestcontainersConfiguration;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresIdentityServiceTests extends AbstractIdentityServiceTests {}
