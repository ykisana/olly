package io.github.ykisana.olly.voting.result;

import io.github.ykisana.olly.TestcontainersConfiguration;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresResultServiceTests extends AbstractResultServiceTests {}
