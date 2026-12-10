package dev.hooklane.chaos;

import dev.hooklane.common.security.WebhookSigner;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ChaosController {

    private final ChaosService chaosService;

    public ChaosController(ChaosService chaosService) {
        this.chaosService = chaosService;
    }

    @PostMapping(value = {"/webhook", "/webhook/{tag}"}, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> receive(
            @PathVariable(required = false) String tag,
            @RequestHeader(value = WebhookSigner.HEADER_WEBHOOK_ID, required = false) String webhookId,
            @RequestHeader(value = WebhookSigner.HEADER_WEBHOOK_TIMESTAMP, required = false) String timestamp,
            @RequestHeader(value = WebhookSigner.HEADER_WEBHOOK_SIGNATURE, required = false) String signature,
            @RequestBody(required = false) String payload
    ) {
        ChaosService.ReceiptOutcome outcome = chaosService.handleWebhook(
                webhookId, timestamp, signature, payload == null ? "" : payload
        );
        return ResponseEntity.status(outcome.statusCode()).body(outcome.body());
    }

    @PostMapping("/chaos/mode")
    public ChaosService.ChaosConfig setMode(@RequestBody ChaosService.ChaosConfig config) {
        return chaosService.updateConfig(config);
    }

    @GetMapping("/chaos/stats")
    public ChaosService.ChaosStats stats() {
        return chaosService.stats();
    }

    @PostMapping("/chaos/reset")
    public ResponseEntity<Void> reset() {
        chaosService.reset();
        return ResponseEntity.noContent().build();
    }
}
