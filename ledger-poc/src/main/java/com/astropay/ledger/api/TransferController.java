package com.astropay.ledger.api;

import com.astropay.ledger.application.dto.TransferRequest;
import com.astropay.ledger.application.dto.TransferResult;
import com.astropay.ledger.application.service.TransferService;
import io.micrometer.tracing.Tracer;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/transfers")
@RequiredArgsConstructor
@Slf4j
public class TransferController {
    
    private final TransferService transferService;
    private final Tracer tracer;
    
    @PostMapping
    public ResponseEntity<TransferResult> transfer(@Valid @RequestBody TransferRequest request) {
        log.info("Received transfer request: idempotencyKey={}", request.getIdempotencyKey());
        
        if (tracer.currentSpan() != null) {
            tracer.currentSpan().tag("idempotency.key", request.getIdempotencyKey());
        }
        
        try {
            TransferResult result = transferService.transfer(request);
            return ResponseEntity.ok(result);
        } catch (Exception e) {
            log.error("Transfer failed: idempotencyKey={}", request.getIdempotencyKey(), e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(TransferResult.builder()
                            .status("FAILED")
                            .message(e.getMessage())
                            .build());
        }
    }
}
