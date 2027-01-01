package io.github.ykisana.olly.identity.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.Page;
import io.github.ykisana.olly.PageRequest;
import io.github.ykisana.olly.identity.ApiKeyNotFoundException;
import io.github.ykisana.olly.identity.ApiKeyService;
import io.github.ykisana.olly.identity.ApiKeyStateException;
import io.github.ykisana.olly.identity.CreatedApiKey;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

@ConditionalOnRole(Role.API)
@Tag(name = "API keys")
@RestController
@RequestMapping("/api/{version}")
class ApiKeyController {
  private final ApiKeyService apiKeys;

  ApiKeyController(ApiKeyService apiKeys) {
    this.apiKeys = apiKeys;
  }

  @PostMapping(path = "/api-keys", version = "v1")
  @ResponseStatus(HttpStatus.CREATED)
  ResponseEntity<CreatedApiKeyResponse> createApiKey(
      @Valid @RequestBody CreateApiKeyRequest request, UriComponentsBuilder uri) {
    CreatedApiKey created = apiKeys.create(request.name());
    URI location = uri.path("/api/v1/api-keys/{id}").buildAndExpand(created.key().id()).toUri();
    return ResponseEntity.created(location).body(CreatedApiKeyResponse.from(created));
  }

  @GetMapping(path = "/api-keys", version = "v1")
  Page<ApiKeyResponse> listApiKeys(
      @RequestParam(required = false) String after, @RequestParam(required = false) Integer limit) {
    return apiKeys.list(PageRequest.of(after, limit)).map(ApiKeyResponse::from);
  }

  @GetMapping(path = "/api-keys/{id}", version = "v1")
  ApiKeyResponse getApiKey(@PathVariable UUID id) {
    return apiKeys
        .find(id)
        .map(ApiKeyResponse::from)
        .orElseThrow(() -> new ApiKeyNotFoundException(id));
  }

  @DeleteMapping(path = "/api-keys/{id}", version = "v1")
  ApiKeyResponse revokeApiKey(@PathVariable UUID id) {
    return ApiKeyResponse.from(apiKeys.revoke(id));
  }

  @ExceptionHandler(ApiKeyNotFoundException.class)
  ProblemDetail notFound(ApiKeyNotFoundException e) {
    return problem(HttpStatus.NOT_FOUND, "API key not found", e);
  }

  @ExceptionHandler(ApiKeyStateException.class)
  ProblemDetail conflict(ApiKeyStateException e) {
    return problem(HttpStatus.CONFLICT, "API key state conflict", e);
  }

  @ExceptionHandler(IllegalArgumentException.class)
  ProblemDetail badRequest(IllegalArgumentException e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid API key request", e);
  }

  private static ProblemDetail problem(HttpStatus status, String title, RuntimeException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, e.getMessage());
    problem.setTitle(title);
    return problem;
  }
}
