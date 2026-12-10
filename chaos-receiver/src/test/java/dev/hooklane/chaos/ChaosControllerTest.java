package dev.hooklane.chaos;

import dev.hooklane.common.security.ApiKeyHasher;
import dev.hooklane.common.security.WebhookSigner;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(ChaosController.class)
@Import(ChaosService.class)
class ChaosControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ChaosService chaosService;

    @BeforeEach
    void setUp() {
        chaosService.reset();
        chaosService.updateConfig(new ChaosService.ChaosConfig(ChaosMode.OK, 0, 0.0, 200, null, null));
    }

    @Test
    void tracksUniqueAndDuplicateWebhooksAndDualSecretVerification() throws Exception {
        String oldSecret = ApiKeyHasher.generateSigningSecret();
        String newSecret = ApiKeyHasher.generateSigningSecret();
        chaosService.updateConfig(new ChaosService.ChaosConfig(ChaosMode.OK, 0, 0.0, 200, newSecret, oldSecret));

        String payload = "{\"amount\":420}";
        long ts = Instant.now().getEpochSecond();
        String dualSig = WebhookSigner.signWithSecrets("del_1", ts, payload, List.of(newSecret, oldSecret));

        // First delivery -> unique
        mockMvc.perform(post("/webhook")
                        .header(WebhookSigner.HEADER_WEBHOOK_ID, "del_1")
                        .header(WebhookSigner.HEADER_WEBHOOK_TIMESTAMP, String.valueOf(ts))
                        .header(WebhookSigner.HEADER_WEBHOOK_SIGNATURE, dualSig)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk());

        // Second delivery with same id -> duplicate
        mockMvc.perform(post("/webhook/custom")
                        .header(WebhookSigner.HEADER_WEBHOOK_ID, "del_1")
                        .header(WebhookSigner.HEADER_WEBHOOK_TIMESTAMP, String.valueOf(ts))
                        .header(WebhookSigner.HEADER_WEBHOOK_SIGNATURE, dualSig)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk());

        // Bad signature -> 401
        mockMvc.perform(post("/webhook")
                        .header(WebhookSigner.HEADER_WEBHOOK_ID, "del_2")
                        .header(WebhookSigner.HEADER_WEBHOOK_TIMESTAMP, String.valueOf(ts))
                        .header(WebhookSigner.HEADER_WEBHOOK_SIGNATURE, "v1,bad")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(get("/chaos/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalReceived").value(2))
                .andExpect(jsonPath("$.uniqueReceived").value(1))
                .andExpect(jsonPath("$.duplicateCount").value(1))
                .andExpect(jsonPath("$.signatureValidCount").value(2))
                .andExpect(jsonPath("$.signatureInvalidCount").value(1));
    }

    @Test
    void supportsSlowFlakyHangAndFixedStatusModesAndReset() throws Exception {
        mockMvc.perform(post("/chaos/mode")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"mode\":\"FIXED_STATUS\",\"fixedStatusCode\":429}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mode").value("FIXED_STATUS"));

        mockMvc.perform(post("/webhook").content("{}"))
                .andExpect(status().isTooManyRequests());

        chaosService.updateConfig(new ChaosService.ChaosConfig(ChaosMode.SLOW, 5, 0.0, 200, null, null));
        mockMvc.perform(post("/webhook").header(WebhookSigner.HEADER_WEBHOOK_ID, "s1").content("{}"))
                .andExpect(status().isOk());

        chaosService.updateConfig(new ChaosService.ChaosConfig(ChaosMode.FLAKY, 0, 1.0, 503, null, null));
        mockMvc.perform(post("/webhook").content("{}"))
                .andExpect(status().isServiceUnavailable());

        chaosService.updateConfig(new ChaosService.ChaosConfig(ChaosMode.HANG, 5, 0.0, 504, null, null));
        mockMvc.perform(post("/webhook").content("{}"))
                .andExpect(status().isGatewayTimeout());

        mockMvc.perform(post("/chaos/reset")).andExpect(status().isNoContent());
        assertThat(chaosService.stats().totalReceived()).isZero();
    }
}
