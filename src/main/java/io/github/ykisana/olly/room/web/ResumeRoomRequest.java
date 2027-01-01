package io.github.ykisana.olly.room.web;

import jakarta.validation.constraints.NotBlank;

record ResumeRoomRequest(@NotBlank String token) {}
