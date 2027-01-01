package io.github.ykisana.olly;

import static io.github.ykisana.olly.DependencyUnavailableException.ADVICE;
import static io.github.ykisana.olly.DependencyUnavailableException.RETRY_AFTER;

import graphql.ErrorClassification;
import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;

/** Tells clients to try again soon when a service Olly depends on can't answer. */
@ControllerAdvice
class DependencyUnavailableAdvice {
  private static final Logger logger = LoggerFactory.getLogger(DependencyUnavailableAdvice.class);

  @ExceptionHandler({
    DependencyUnavailableException.class,
    DataAccessResourceFailureException.class,
    CannotCreateTransactionException.class,
    TransactionSystemException.class // The database went away before the commit or the rollback.
  })
  ResponseEntity<ProblemDetail> overHttp(RuntimeException e) {
    log(e);
    ProblemDetail problem =
        ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, ADVICE);
    problem.setTitle("Temporarily unavailable");
    return ResponseEntity.status(problem.getStatus())
        .header(HttpHeaders.RETRY_AFTER, Long.toString(RETRY_AFTER.toSeconds()))
        .body(problem);
  }

  @GraphQlExceptionHandler({
    DependencyUnavailableException.class,
    DataAccessResourceFailureException.class,
    CannotCreateTransactionException.class,
    TransactionSystemException.class
  })
  GraphQLError overGraphQl(RuntimeException e, DataFetchingEnvironment environment) {
    log(e);
    return GraphQLError.newError()
        .errorType(ErrorClassification.errorClassification("SERVICE_UNAVAILABLE"))
        .message(ADVICE)
        .extensions(Map.of("retryAfterSeconds", RETRY_AFTER.toSeconds()))
        .path(environment.getExecutionStepInfo().getPath())
        .location(environment.getField().getSourceLocation())
        .build();
  }

  /** Without the stack trace, because an outage fails many requests the same way. */
  private static void log(RuntimeException e) {
    logger.warn("{}: {}", e.getMessage(), String.valueOf(e.getCause()));
  }
}
