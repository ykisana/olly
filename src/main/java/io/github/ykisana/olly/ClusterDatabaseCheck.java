package io.github.ykisana.olly;

import io.github.ykisana.olly.OllyProperties.Mode;
import org.springframework.boot.jdbc.DatabaseDriver;
import org.springframework.boot.jdbc.autoconfigure.JdbcConnectionDetails;
import org.springframework.stereotype.Component;

/** Stops a cluster's instance that would keep its data in a database of its own. */
@Component
class ClusterDatabaseCheck {
  ClusterDatabaseCheck(OllyProperties olly, JdbcConnectionDetails database) {
    if (olly.mode() == Mode.CLUSTER
        && DatabaseDriver.fromJdbcUrl(database.getJdbcUrl()) == DatabaseDriver.H2) {
      // Doesn't show the URL, because it can have a password in it.
      throw new IllegalStateException(
          "olly.mode=cluster needs a PostgreSQL database that all instances share: set"
              + " spring.datasource.url");
    }
  }
}
