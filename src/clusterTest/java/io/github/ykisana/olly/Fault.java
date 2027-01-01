package io.github.ykisana.olly;

import static org.awaitility.Awaitility.await;

import com.github.dockerjava.api.DockerClient;
import java.time.Duration;
import java.util.List;
import org.testcontainers.DockerClientFactory;

/** A way for one container of the cluster to fail. */
enum Fault {
  KILLED_API("api"),
  KILLED_GATEWAY("gateway"),
  KILLED_CORE("core"),
  /** Another broker each time, because the last one doesn't lead any partitions for a while. */
  KILLED_BROKER("kafka-") {
    private int kills;

    @Override
    String service() {
      return super.service() + (1 + kills++ % 3);
    }
  },
  PAUSED_VALKEY("valkey") {
    @Override
    Repair cause() throws InterruptedException {
      String container = container();
      docker.pauseContainerCmd(container).exec();
      try {
        Thread.sleep(Duration.ofSeconds(6));
      } finally {
        docker.unpauseContainerCmd(container).exec();
      }
      return () -> {};
    }
  };

  private static final DockerClient docker = DockerClientFactory.lazyClient();

  private final String service;

  Fault(String service) {
    this.service = service;
  }

  /** Makes the container fail, until the returned repair is closed if it doesn't recover itself. */
  Repair cause() throws InterruptedException {
    String container = container();
    docker.killContainerCmd(container).exec();
    return () -> {
      docker.startContainerCmd(container).exec();
      await()
          .atMost(Duration.ofMinutes(3))
          .pollInterval(Duration.ofSeconds(1))
          .until(() ->
              "healthy"
                  .equals(
                      docker
                          .inspectContainerCmd(container)
                          .exec()
                          .getState()
                          .getHealth()
                          .getStatus()));
    };
  }

  String service() {
    return service;
  }

  String container() {
    return docker
        .listContainersCmd()
        .withLabelFilter(
            List.of(
                "com.docker.compose.project=olly-cluster",
                "com.docker.compose.service=" + service()))
        .exec()
        .getFirst()
        .getId();
  }

  interface Repair extends AutoCloseable {
    @Override
    void close();
  }
}
