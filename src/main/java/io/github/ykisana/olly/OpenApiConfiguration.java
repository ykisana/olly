package io.github.ykisana.olly;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.info.License;
import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.IntegerSchema;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.ObjectSchema;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.media.StringSchema;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.responses.ApiResponses;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import io.swagger.v3.oas.models.servers.Server;
import java.util.List;
import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Describes what every REST operation has in common, for {@code /v3/api-docs}. */
@Configuration(proxyBeanMethods = false)
class OpenApiConfiguration {
  private static final String PROBLEM = "Problem";
  private static final String BEARER = "bearer";
  private static final String API_KEY = "apiKey";

  @Bean
  OpenAPI openApi(OllyProperties olly) {
    OpenAPI api =
        new OpenAPI()
            .info(
                new Info()
                    .title("Olly")
                    .version("v1")
                    .license(new License().name("MIT").identifier("MIT")))
            .servers(List.of(new Server().url("/")))
            .components(
                new Components()
                    .addSecuritySchemes(
                        BEARER,
                        new SecurityScheme()
                            .type(SecurityScheme.Type.HTTP)
                            .scheme("bearer")
                            .description(
                                "An API key, an external JWT or a participant token, if this server accepts"
                                    + " them. Participants can't do what only operators can."))
                    .addSecuritySchemes(
                        API_KEY,
                        new SecurityScheme()
                            .type(SecurityScheme.Type.APIKEY)
                            .in(SecurityScheme.In.HEADER)
                            .name("X-Api-Key"))
                    .addSchemas(PROBLEM, problem())
                    .addResponses(
                        PROBLEM,
                        new ApiResponse()
                            .description("The request failed")
                            .content(
                                new Content()
                                    .addMediaType(
                                        org.springframework.http.MediaType
                                            .APPLICATION_PROBLEM_JSON_VALUE,
                                        new MediaType().schema(new Schema<>().$ref(PROBLEM))))))
            .addSecurityItem(new SecurityRequirement().addList(BEARER))
            .addSecurityItem(new SecurityRequirement().addList(API_KEY));
    if (olly.auth().anonymous().enabled()) {
      api.addSecurityItem(new SecurityRequirement());
    }
    return api;
  }

  private static Schema<?> problem() {
    Schema<?> problem = new ObjectSchema();
    problem
        .addProperty("type", new StringSchema().format("uri-reference"))
        .addProperty("title", new StringSchema())
        .addProperty("status", new IntegerSchema())
        .addProperty("detail", new StringSchema())
        .addProperty("instance", new StringSchema().format("uri-reference"));
    problem.setRequired(List.of("title", "status"));
    return problem;
  }

  @Bean
  OpenApiCustomizer problemResponses() {
    return api ->
        api.getPaths().values().stream()
            .flatMap(path -> path.readOperations().stream())
            .forEach(operation ->
                operation
                    .getResponses()
                    .addApiResponse(ApiResponses.DEFAULT, new ApiResponse().$ref(PROBLEM)));
  }

  @Bean
  OpenApiCustomizer requiredProperties() {
    return api -> api.getComponents().getSchemas().forEach(OpenApiConfiguration::requireProperties);
  }

  /** Responses have all of their properties, except those that say which ones they always have. */
  private static void requireProperties(String name, Schema<?> schema) {
    if (!name.endsWith("Request")
        && schema.getProperties() != null
        && schema.getRequired() == null) {
      schema.setRequired(List.copyOf(schema.getProperties().keySet()));
    }
  }
}
