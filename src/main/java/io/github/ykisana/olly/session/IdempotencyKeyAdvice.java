package io.github.ykisana.olly.session;

import graphql.GraphQLError;
import graphql.schema.DataFetchingEnvironment;
import org.springframework.graphql.data.method.annotation.GraphQlExceptionHandler;
import org.springframework.graphql.execution.ErrorType;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;

/** Answers the same way for everything that takes an idempotency key. */
@ControllerAdvice
class IdempotencyKeyAdvice {
  @ExceptionHandler
  ProblemDetail invalid(InvalidIdempotencyKeyException e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid idempotency key", e);
  }

  @ExceptionHandler
  ProblemDetail reused(IdempotencyKeyReusedException e) {
    return problem(HttpStatus.UNPROCESSABLE_CONTENT, "Idempotency key reused", e);
  }

  @GraphQlExceptionHandler
  GraphQLError overGraphQl(IdempotencyKeyReusedException e, DataFetchingEnvironment environment) {
    return GraphQLError.newError()
        .errorType(ErrorType.BAD_REQUEST)
        .message(e.getMessage())
        .path(environment.getExecutionStepInfo().getPath())
        .location(environment.getField().getSourceLocation())
        .build();
  }

  private static ProblemDetail problem(HttpStatus status, String title, RuntimeException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, e.getMessage());
    problem.setTitle(title);
    return problem;
  }
}
