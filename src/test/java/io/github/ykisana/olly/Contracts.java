package io.github.ykisana.olly;

import static org.assertj.core.api.Assertions.assertThat;

import com.networknt.schema.Schema;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/** Checks what Olly sends and accepts against the contracts published for its clients. */
public final class Contracts {
  public static final Path DIRECTORY = Path.of("docs/contracts");

  /** Reads JSON too, which is also YAML. */
  private static final YAMLMapper YAML = new YAMLMapper();

  private Contracts() {}

  /**
   * @param schema a file in {@link #DIRECTORY}, followed by {@code #} and a JSON pointer if the
   *     schema is only a part of it
   */
  public static void assertMatches(JsonNode value, String schema) {
    SchemaLocation location = SchemaLocation.of("contracts:" + schema);
    Schema loaded =
        SchemaRegistry.withDefaultDialect(
                SpecificationVersion.DRAFT_2020_12,
                registry ->
                    registry.schemas(
                        Map.of("contracts:" + schema.split("#")[0], read(schema.split("#")[0]))))
            .getSchema(location);
    assertThat(
            loaded.validate(
                value,
                validation ->
                    validation.executionConfig(config -> config.formatAssertionsEnabled(true))))
        .as("%s as %s", value, schema)
        .isEmpty();
  }

  private static String read(String file) {
    try {
      return YAML.readTree(Files.readString(DIRECTORY.resolve(file))).toString();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
