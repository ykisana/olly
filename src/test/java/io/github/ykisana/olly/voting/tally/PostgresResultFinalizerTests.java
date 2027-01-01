package io.github.ykisana.olly.voting.tally;

import io.github.ykisana.olly.TestcontainersConfiguration;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresResultFinalizerTests extends AbstractResultFinalizerTests {}
