package io.github.ykisana.olly.voting;

import io.github.ykisana.olly.TestcontainersConfiguration;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresLargeQuizTests extends AbstractLargeQuizTests {}
