package dev.hooklane.worker.delivery;

import com.sun.net.httpserver.HttpServer;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryJob;
import dev.hooklane.common.security.ApiKeyHasher;
import dev.hooklane.common.security.UrlSafetyValidator;
import dev.hooklane.common.security.WebhookSigner;
import dev.hooklane.worker.config.WorkerConfig;
import dev.hooklane.worker.config.WorkerProperties;
import dev.hooklane.worker.domain.EndpointSnapshot;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class HttpWebhookDispatcherTest {

    private HttpServer server;
    private CloseableHttpClient httpClient;
    private HttpWebhookDispatcher dispatcher;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        WorkerProperties props = new WorkerProperties(1000, 1000, 20, 10, true, 256, 10);
        httpClient = new WorkerConfig().webhookHttpClient(props);
        dispatcher = new HttpWebhookDispatcher(httpClient, new UrlSafetyValidator(true), props);
    }

    @AfterEach
    void tearDown() throws Exception {
        httpClient.close();
        server.stop(0);
    }

    @Test
    void signsWithDualSecretsDuringRotationGraceWindowAndSucceedsOn200() {
        String newSecret = ApiKeyHasher.generateSigningSecret();
        String oldSecret = ApiKeyHasher.generateSigningSecret();
        AtomicReference<String> receivedSig = new AtomicReference<>();
        AtomicReference<String> receivedId = new AtomicReference<>();
        AtomicReference<String> receivedTs = new AtomicReference<>();
        AtomicReference<String> receivedSeq = new AtomicReference<>();

        server.createContext("/ok", exchange -> {
            receivedSig.set(exchange.getRequestHeaders().getFirst(WebhookSigner.HEADER_WEBHOOK_SIGNATURE));
            receivedId.set(exchange.getRequestHeaders().getFirst(WebhookSigner.HEADER_WEBHOOK_ID));
            receivedTs.set(exchange.getRequestHeaders().getFirst(WebhookSigner.HEADER_WEBHOOK_TIMESTAMP));
            receivedSeq.set(exchange.getRequestHeaders().getFirst(WebhookSigner.HEADER_WEBHOOK_SEQUENCE));
            byte[] resp = "{\"received\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, resp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(resp);
            }
        });

        int port = server.getAddress().getPort();
        EndpointSnapshot endpoint = new EndpointSnapshot(
                UUID.randomUUID(), UUID.randomUUID(), "http://127.0.0.1:" + port + "/ok",
                newSecret, oldSecret, Instant.now().plusSeconds(3600), true, 100, 10
        );
        DeliveryJob job = DeliveryJob.initial(
                UUID.randomUUID(), UUID.randomUUID(), endpoint.applicationId(), endpoint.id(),
                "payment.succeeded", "{\"amount\":999}", 7L, Instant.now(), false
        );

        HttpWebhookDispatcher.DispatchResult result = dispatcher.dispatch(job, endpoint);

        assertThat(result.outcome()).isEqualTo(AttemptOutcome.SUCCEEDED);
        assertThat(result.httpStatus()).isEqualTo(200);
        assertThat(receivedSeq.get()).isEqualTo("7");
        assertThat(WebhookSigner.verify(receivedId.get(), receivedTs.get(), receivedSig.get(), job.payload(), newSecret)).isTrue();
        assertThat(WebhookSigner.verify(receivedId.get(), receivedTs.get(), receivedSig.get(), job.payload(), oldSecret)).isTrue();
    }

    @Test
    void classifies5xxAsRetryableAnd4xxAsPermanentAndBlocksSsrf() {
        server.createContext("/err503", exchange -> {
            exchange.sendResponseHeaders(503, -1);
            exchange.close();
        });
        server.createContext("/err400", exchange -> {
            exchange.sendResponseHeaders(400, -1);
            exchange.close();
        });
        int port = server.getAddress().getPort();
        String secret = ApiKeyHasher.generateSigningSecret();

        EndpointSnapshot ep503 = new EndpointSnapshot(
                UUID.randomUUID(), UUID.randomUUID(), "http://127.0.0.1:" + port + "/err503",
                secret, null, null, true, 100, 10
        );
        EndpointSnapshot ep400 = new EndpointSnapshot(
                UUID.randomUUID(), UUID.randomUUID(), "http://127.0.0.1:" + port + "/err400",
                secret, null, null, true, 100, 10
        );
        DeliveryJob job = DeliveryJob.initial(
                UUID.randomUUID(), UUID.randomUUID(), ep503.applicationId(), ep503.id(),
                "order.failed", "{}", 1L, Instant.now(), false
        );

        assertThat(dispatcher.dispatch(job, ep503).outcome()).isEqualTo(AttemptOutcome.RETRYABLE_FAILURE);
        assertThat(dispatcher.dispatch(job, ep400).outcome()).isEqualTo(AttemptOutcome.PERMANENT_FAILURE);

        // Strict SSRF validator blocks loopback
        WorkerProperties strictProps = new WorkerProperties(1000, 1000, 20, 10, false, 256, 10);
        HttpWebhookDispatcher strictDispatcher = new HttpWebhookDispatcher(httpClient, new UrlSafetyValidator(false), strictProps);
        assertThat(strictDispatcher.dispatch(job, ep503).outcome()).isEqualTo(AttemptOutcome.SSRF_BLOCKED);
    }
}
