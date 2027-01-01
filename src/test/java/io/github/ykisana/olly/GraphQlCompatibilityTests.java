package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;

import graphql.schema.GraphQLSchema;
import graphql.schema.diff.DiffEvent;
import graphql.schema.diff.SchemaDiff;
import graphql.schema.diff.SchemaDiffSet;
import graphql.schema.diff.reporting.CapturingReporter;
import graphql.schema.idl.SchemaGenerator;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Runs for pull requests, where CI provides the schema files of the branch they go into, and says
 * whether their title allows breaking changes.
 */
@EnabledIfEnvironmentVariable(named = "BASE_GRAPHQL_SCHEMA", matches = ".+")
class GraphQlCompatibilityTests {
  @Test
  void clientsOfTheCurrentSchemaKeepWorking() throws IOException {
    GraphQLSchema before = schema(Path.of(System.getenv("BASE_GRAPHQL_SCHEMA")));
    GraphQLSchema after = schema(Path.of("src/main/resources/graphql"));
    CapturingReporter changes = new CapturingReporter();

    new SchemaDiff().diffSchema(SchemaDiffSet.diffSetFromSdl(before, after), changes);

    if (System.getenv("ALLOW_BREAKING") == null) {
      assertThat(changes.getBreakages()).extracting(DiffEvent::getReasonMsg).isEmpty();
    }
  }

  private static GraphQLSchema schema(Path directory) throws IOException {
    try (var files = Files.list(directory)) {
      return SchemaGenerator.createdMockedSchema(
          files.sorted().map(GraphQlCompatibilityTests::read).collect(Collectors.joining("\n")));
    }
  }

  private static String read(Path file) {
    try {
      return Files.readString(file);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
