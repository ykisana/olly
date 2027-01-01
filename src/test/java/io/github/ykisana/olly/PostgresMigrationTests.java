package io.github.ykisana.olly;

import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresMigrationTests extends AbstractMigrationTests {}
