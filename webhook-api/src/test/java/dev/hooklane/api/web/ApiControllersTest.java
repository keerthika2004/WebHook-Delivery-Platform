package dev.hooklane.api.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import dev.hooklane.api.domain.DomainRecords.DeliveryAttemptRecord;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.domain.DomainRecords.EventRecord;
import dev.hooklane.api.repository.DeliveryAttemptRepository;
import dev.hooklane.api.repository.DeliveryRepository;
import dev.hooklane.api.security.ApiKeyAuthFilter;
import dev.hooklane.api.security.ApiKeyAuthService;
import dev.hooklane.api.service.ApplicationService;
import dev.hooklane.api.service.DeliverySseService;
import dev.hooklane.api.service.DlqReplayService;
import dev.hooklane.api.service.EndpointService;
import dev.hooklane.api.service.EventIngestionService;
import dev.hooklane.api.service.RootCauseAnalysisService;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class ApiControllersTest {

    @Mock
    private ApiKeyAuthService authService;
    @Mock
    private ApplicationService applicationService;
    @Mock
    private EndpointService endpointService;
    @Mock
    private RootCauseAnalysisService rcaService;
    @Mock
    private EventIngestionService eventIngestionService;
    @Mock
    private DeliveryRepository deliveryRepository;
    @Mock
    private DeliveryAttemptRepository attemptRepository;
    @Mock
    private DlqReplayService dlqReplayService;
    @Mock
    private DeliverySseService deliverySseService;

    private MockMvc mockMvc;
    private UUID appId;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        appId = UUID.randomUUID();
        mockMvc = MockMvcBuilders.standaloneSetup(
                        new ApplicationController(applicationService),
                        new EndpointController(endpointService, rcaService),
                        new EventController(eventIngestionService, mapper),
                        new DeliveryController(deliveryRepository, attemptRepository, dlqReplayService, deliverySseService)
                )
                .setControllerAdvice(new ApiExceptionHandler())
                .addFilters(new ApiKeyAuthFilter(authService))
                .setMessageConverters(new MappingJackson2HttpMessageConverter(mapper))
                .build();
    }

    @Test
    void rejectsMissingApiKeyAndSupportsApplicationsLifecycle() throws Exception {
        Instant now = Instant.now();
        ApplicationRecord app = new ApplicationRecord(appId, "Payments", "hash", "hl_live_abc", now);
        when(applicationService.create("Payments")).thenReturn(new ApplicationService.CreatedApplication(app, "hl_live_secret"));
        when(authService.authenticate(null)).thenReturn(Optional.empty());
        when(authService.authenticate("hl_live_secret")).thenReturn(Optional.of(appId));
        when(applicationService.findById(appId)).thenReturn(Optional.of(app));

        // Bootstrap POST /api/v1/applications requires no API key
        mockMvc.perform(post("/api/v1/applications")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"Payments\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.apiKey").value("hl_live_secret"));

        // Protected route without key -> 401
        mockMvc.perform(get("/api/v1/applications/me"))
                .andExpect(status().isUnauthorized());

        // Protected route with Bearer key -> 200
        mockMvc.perform(get("/api/v1/applications/me")
                        .header("Authorization", "Bearer hl_live_secret"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("Payments"));
    }

    @Test
    void exercisesEndpointsEventsDeliveriesRotationDiagnoseAndReplayApis() throws Exception {
        Instant now = Instant.now();
        UUID epId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID delId = UUID.randomUUID();

        when(authService.authenticate("k1")).thenReturn(Optional.of(appId));

        EndpointRecord ep = new EndpointRecord(
                epId, appId, "https://customer.example.com/hook", "primary",
                "whsec_abc", null, null, true, 100, 10, List.of("order.paid"), 1L, now, now
        );
        when(endpointService.create(eq(appId), anyString(), any(), any(), any(), any())).thenReturn(ep);
        when(endpointService.list(appId)).thenReturn(List.of(ep));
        when(endpointService.get(appId, epId)).thenReturn(ep);
        when(endpointService.update(eq(appId), eq(epId), any(), any(), any(), any(), any(), any())).thenReturn(ep);
        when(endpointService.rotateSecret(appId, epId, 24)).thenReturn(ep);
        when(rcaService.diagnoseEndpoint(appId, epId))
                .thenReturn(new RootCauseAnalysisService.DiagnosisResult(epId, "Summary", "Cause", "Action", "RULE_BASED", false, 2));

        mockMvc.perform(post("/api/v1/endpoints").header("X-API-Key", "k1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"url\":\"https://customer.example.com/hook\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.signingSecret").value("whsec_abc"));

        mockMvc.perform(get("/api/v1/endpoints").header("X-API-Key", "k1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(epId.toString()));

        mockMvc.perform(get("/api/v1/endpoints/" + epId).header("X-API-Key", "k1"))
                .andExpect(status().isOk());

        mockMvc.perform(patch("/api/v1/endpoints/" + epId).header("X-API-Key", "k1")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"enabled\":true}"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/endpoints/" + epId + "/rotate-secret").header("X-API-Key", "k1")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"gracePeriodHours\":24}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.signingSecret").value("whsec_abc"));

        mockMvc.perform(post("/api/v1/endpoints/" + epId + "/diagnose").header("X-API-Key", "k1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.source").value("RULE_BASED"));

        mockMvc.perform(delete("/api/v1/endpoints/" + epId).header("X-API-Key", "k1"))
                .andExpect(status().isNoContent());

        // Events & Deliveries
        EventRecord event = new EventRecord(eventId, appId, "order.paid", "k-1", "{\"amt\":10}", now);
        DeliveryRecord del = new DeliveryRecord(delId, eventId, appId, epId, 1L, DeliveryStatus.DEAD, 6, null, 503, "HTTP 503", null, now, now, now);
        DeliveryAttemptRecord att = new DeliveryAttemptRecord(UUID.randomUUID(), delId, epId, 1, AttemptOutcome.RETRYABLE_FAILURE, 503, 40L, "err", "HTTP 503", now);

        when(eventIngestionService.ingest(eq(appId), eq("order.paid"), eq("k-1"), anyString()))
                .thenReturn(new EventIngestionService.IngestResult(event, List.of(del), false));
        when(eventIngestionService.findEvent(appId, eventId)).thenReturn(Optional.of(event));
        when(deliveryRepository.findByApplicationId(appId, null, null, 50)).thenReturn(List.of(del));
        when(deliveryRepository.findByIdAndApplicationId(delId, appId)).thenReturn(Optional.of(del));
        when(attemptRepository.findByDeliveryId(delId)).thenReturn(List.of(att));
        when(dlqReplayService.replaySingle(appId, delId)).thenReturn(del);
        when(dlqReplayService.replayDeadForEndpoint(eq(appId), eq(epId), any(), eq(100), eq(50)))
                .thenReturn(new DlqReplayService.BulkReplayResult(epId, 1, 50, List.of(delId)));
        when(deliverySseService.subscribe(appId)).thenReturn(new SseEmitter());

        mockMvc.perform(post("/api/v1/events").header("X-API-Key", "k1").header("Idempotency-Key", "k-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventType\":\"order.paid\",\"payload\":{\"amt\":10}}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.enqueuedDeliveries").value(1));

        mockMvc.perform(get("/api/v1/events/" + eventId).header("X-API-Key", "k1"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/deliveries").header("X-API-Key", "k1"))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/deliveries/" + delId).header("X-API-Key", "k1"))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/deliveries/" + delId + "/attempts").header("X-API-Key", "k1"))
                .andExpect(status().isOk());
        mockMvc.perform(post("/api/v1/deliveries/" + delId + "/replay").header("X-API-Key", "k1"))
                .andExpect(status().isAccepted());
        mockMvc.perform(post("/api/v1/deliveries/replay-dlq").header("X-API-Key", "k1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"endpointId\":\"" + epId + "\",\"ratePerSec\":50}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.replayedCount").value(1));
        mockMvc.perform(get("/api/v1/deliveries/stream").header("X-API-Key", "k1"))
                .andExpect(status().isOk());

        // Exception handlers (404 + 400)
        UUID missing = UUID.randomUUID();
        when(endpointService.get(appId, missing)).thenThrow(new NoSuchElementException("Endpoint not found"));
        mockMvc.perform(get("/api/v1/endpoints/" + missing).header("X-API-Key", "k1"))
                .andExpect(status().isNotFound());

        when(applicationService.create("bad")).thenThrow(new IllegalArgumentException("bad name"));
        mockMvc.perform(post("/api/v1/applications").contentType(MediaType.APPLICATION_JSON).content("{\"name\":\"bad\"}"))
                .andExpect(status().isBadRequest());
    }
}
