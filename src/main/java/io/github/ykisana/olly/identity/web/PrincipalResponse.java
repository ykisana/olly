package io.github.ykisana.olly.identity.web;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.Anonymous;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ApiKeyPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ExternalPrincipal;
import io.github.ykisana.olly.identity.AuthenticatedPrincipal.ParticipantPrincipal;
import io.swagger.v3.oas.annotations.media.Schema;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
@Schema(requiredProperties = {"method", "tenantId"})
record PrincipalResponse(
    String method,
    UUID tenantId,
    UUID keyId,
    String name,
    UUID participantId,
    String subject,
    String issuer) {
  static PrincipalResponse from(AuthenticatedPrincipal principal) {
    return switch (principal) {
      case Anonymous a ->
          new PrincipalResponse(a.method(), a.tenantId(), null, null, null, null, null);
      case ApiKeyPrincipal k ->
          new PrincipalResponse(k.method(), k.tenantId(), k.keyId(), k.name(), null, null, null);
      case ParticipantPrincipal p ->
          new PrincipalResponse(
              p.method(), p.tenantId(), null, null, p.participantId(), null, null);
      case ExternalPrincipal e ->
          new PrincipalResponse(
              e.method(), e.tenantId(), null, null, null, e.subject(), e.issuer());
    };
  }
}
