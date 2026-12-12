package com.fulfil.orders;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;

@RestController
class OrdersApi {
    record Item(@NotNull @Pattern(regexp="[A-Z0-9_-]{1,64}") String sku,
                @Min(1) @Max(1000) int quantity) {}
    record Request(@NotEmpty @Size(max=100) List<@NotNull @Valid Item> items) {}
    record Receipt(UUID orderId, int version) {}

    private final Saga saga;

    OrdersApi(Saga saga) { this.saga = saga; }

    @PostMapping("/orders")
    @ResponseStatus(HttpStatus.ACCEPTED)
    Receipt create(@AuthenticationPrincipal Jwt principal,
                   @RequestHeader("Idempotency-Key") @NotBlank @Size(max=128) String key,
                   @Valid @RequestBody Request request) {
        return saga.create(principal.getSubject(), key, request);
    }
}
