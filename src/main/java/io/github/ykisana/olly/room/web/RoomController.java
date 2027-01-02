package io.github.ykisana.olly.room.web;

import io.github.ykisana.olly.ConditionalOnRole;
import io.github.ykisana.olly.OllyProperties.NodeSettings.Role;
import io.github.ykisana.olly.room.InvalidRoomTokenException;
import io.github.ykisana.olly.room.OpenedRoom;
import io.github.ykisana.olly.room.RoomInputException;
import io.github.ykisana.olly.room.RoomNotFoundException;
import io.github.ykisana.olly.room.RoomService;
import io.github.ykisana.olly.room.RoomStateException;
import io.github.ykisana.olly.room.UnknownRoomGameException;
import io.github.ykisana.olly.session.SessionNotFoundException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

@ConditionalOnRole(Role.API)
@Tag(name = "Rooms")
@RestController
@RequestMapping("/api/{version}")
class RoomController {
  private final RoomService rooms;

  RoomController(RoomService rooms) {
    this.rooms = rooms;
  }

  @Operation(
      description =
          "Send a room token of your own, 32 random bytes in Base64 for URLs without padding, to"
              + " repeat the request safely if its answer gets lost. Olly makes one up otherwise.")
  @PostMapping(path = "/sessions/{sessionId}/room", version = "v1")
  @ResponseStatus(HttpStatus.CREATED)
  ResponseEntity<OpenedRoomResponse> openRoom(
      @PathVariable UUID sessionId,
      @RequestHeader(name = "X-Room-Token", required = false) String token,
      UriComponentsBuilder uri) {
    OpenedRoom opened = rooms.openForSession(sessionId, token);
    URI location = uri.path("/api/v1/rooms/{id}").buildAndExpand(opened.roomId()).toUri();
    return ResponseEntity.created(location).body(OpenedRoomResponse.from(opened));
  }

  @GetMapping(path = "/rooms/{roomId}", version = "v1")
  RoomSummaryResponse getRoom(@PathVariable UUID roomId) {
    return rooms
        .find(roomId)
        .map(RoomSummaryResponse::from)
        .orElseThrow(() -> new RoomNotFoundException(roomId));
  }

  @GetMapping(path = "/sessions/{sessionId}/room", version = "v1")
  RoomSummaryResponse getSessionRoom(@PathVariable UUID sessionId) {
    return rooms
        .findBySessionId(sessionId)
        .map(RoomSummaryResponse::from)
        .orElseThrow(
            () -> new RoomNotFoundException("Session " + sessionId + " has no active room."));
  }

  @Operation(
      description =
          "Send a room token of your own, 32 random bytes in Base64 for URLs without padding, to"
              + " repeat the request safely if its answer gets lost. Olly makes one up otherwise.")
  @PostMapping(path = "/rooms/join", version = "v1")
  @ResponseStatus(HttpStatus.CREATED)
  JoinedRoomResponse joinRoom(
      @RequestHeader(name = "X-Room-Token", required = false) String token,
      @Valid @RequestBody JoinRoomRequest request) {
    return JoinedRoomResponse.from(
        rooms.joinByCode(request.joinCode(), request.displayName(), token));
  }

  @PostMapping(path = "/rooms/{roomId}/resume", version = "v1")
  ResumedRoomResponse resumeRoom(
      @PathVariable UUID roomId, @Valid @RequestBody ResumeRoomRequest request) {
    return ResumedRoomResponse.from(rooms.resume(roomId, request.token()));
  }

  @GetMapping(path = "/rooms/{roomId}/view", version = "v1")
  RoomViewResponse getRoomView(
      @PathVariable UUID roomId, @RequestHeader("X-Room-Token") String token) {
    return RoomViewResponse.from(rooms.view(roomId, token));
  }

  @Operation(
      description =
          "Send an id for the input as inputId or as the Idempotency-Key header, and the same one"
              + " when retrying. If both are sent, they must match.")
  @PostMapping(path = "/rooms/{roomId}/inputs", version = "v1")
  RoomViewResponse submitRoomInput(
      @PathVariable UUID roomId,
      @RequestHeader("X-Room-Token") String token,
      @RequestHeader(name = "Idempotency-Key", required = false) UUID idempotencyKey,
      @Valid @RequestBody RoomInputRequest request) {
    UUID inputId = resolveInputId(request.inputId(), idempotencyKey);
    return RoomViewResponse.from(
        rooms.submitInput(roomId, token, inputId, request.kind(), request.payload()));
  }

  private static UUID resolveInputId(UUID bodyId, UUID headerId) {
    if (bodyId != null && headerId != null && !bodyId.equals(headerId)) {
      throw new IllegalArgumentException(
          "inputId and Idempotency-Key must match when both are sent.");
    }
    UUID resolved = bodyId != null ? bodyId : headerId;
    if (resolved == null) {
      throw new IllegalArgumentException("Either inputId or Idempotency-Key is required.");
    }
    return resolved;
  }

  @ExceptionHandler(SessionNotFoundException.class)
  ProblemDetail sessionNotFound(SessionNotFoundException e) {
    return problem(HttpStatus.NOT_FOUND, "Session not found", e);
  }

  @ExceptionHandler(RoomNotFoundException.class)
  ProblemDetail roomNotFound(RoomNotFoundException e) {
    return problem(HttpStatus.NOT_FOUND, "Room not found", e);
  }

  @ExceptionHandler(InvalidRoomTokenException.class)
  ProblemDetail invalidToken(InvalidRoomTokenException e) {
    return problem(HttpStatus.UNAUTHORIZED, "Invalid room token", e);
  }

  @ExceptionHandler({
    UnknownRoomGameException.class,
    RoomInputException.class,
    IllegalArgumentException.class
  })
  ProblemDetail badRequest(RuntimeException e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid room request", e);
  }

  @ExceptionHandler(RoomStateException.class)
  ProblemDetail conflict(RoomStateException e) {
    return problem(HttpStatus.CONFLICT, "Room state conflict", e);
  }

  private static ProblemDetail problem(HttpStatus status, String title, RuntimeException e) {
    ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, e.getMessage());
    problem.setTitle(title);
    return problem;
  }
}
