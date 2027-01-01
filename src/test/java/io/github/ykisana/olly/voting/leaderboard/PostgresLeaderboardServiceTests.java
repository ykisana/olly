package io.github.ykisana.olly.voting.leaderboard;

import io.github.ykisana.olly.TestcontainersConfiguration;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
class PostgresLeaderboardServiceTests extends AbstractLeaderboardServiceTests {}
