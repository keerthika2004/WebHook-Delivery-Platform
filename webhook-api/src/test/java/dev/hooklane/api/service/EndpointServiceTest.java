package dev.hooklane.api.service;

import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.repository.EndpointRepository;
import dev.hooklane.common.security.UrlSafetyValidator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.net.InetAddress;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EndpointServiceTest {

    @Mock
    private EndpointRepository endpointRepository;

    private EndpointService service;

    @BeforeEach
    void setUp() throws Exception {
        InetAddress publicIp = InetAddress.getByAddress("hooks.customer.com", new byte[]{93, (byte) 184, (byte) 216, 34});
        UrlSafetyValidator validator = new UrlSafetyValidator(false, host -> new InetAddress[]{publicIp});
        service = new EndpointService(endpointRepository, validator);
    }

    @Test
    void createsValidEndpointAndRejectsSsrfUrl() {
        UUID appId = UUID.randomUUID();
        when(endpointRepository.insert(any(), eq(appId), eq("https://hooks.customer.com/cb"), eq("main"), anyString(), eq(100), eq(10), anyList(), any()))
                .thenAnswer(inv -> new EndpointRecord(
                        inv.getArgument(0), appId, inv.getArgument(2), inv.getArgument(3),
                        inv.getArgument(4), null, null, true, 100, 10, List.of(), 0L, Instant.now(), Instant.now()
                ));

        EndpointRecord created = service.create(appId, "https://hooks.customer.com/cb", "main", null, null, List.of());
        assertThat(created.signingSecret()).startsWith("whsec_");

        assertThatThrownBy(() -> service.create(appId, "http://localhost:8080/hook", "bad", 10, 5, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rotatesSecretWithGraceWindowAndThrowsWhenNotFound() {
        UUID appId = UUID.randomUUID();
        UUID epId = UUID.randomUUID();
        Instant exp = Instant.now().plusSeconds(86_400);
        EndpointRecord rotated = new EndpointRecord(
                epId, appId, "https://hooks.customer.com/cb", "main",
                "whsec_new", "whsec_old", exp, true, 100, 10, List.of(), 0L, Instant.now(), Instant.now()
        );

        when(endpointRepository.rotateSecret(eq(epId), eq(appId), anyString(), any(Instant.class), any(Instant.class))).thenReturn(1);
        when(endpointRepository.findByIdAndApplicationId(epId, appId)).thenReturn(Optional.of(rotated));

        EndpointRecord result = service.rotateSecret(appId, epId, 24);
        assertThat(result.signingSecret()).isEqualTo("whsec_new");
        assertThat(result.previousSigningSecret()).isEqualTo("whsec_old");
        assertThat(result.secretRotationExpiresAt()).isEqualTo(exp);
        verify(endpointRepository).rotateSecret(eq(epId), eq(appId), anyString(), any(Instant.class), any(Instant.class));

        when(endpointRepository.rotateSecret(eq(epId), eq(appId), anyString(), any(), any())).thenReturn(0);
        assertThatThrownBy(() -> service.rotateSecret(appId, epId, 24))
                .isInstanceOf(NoSuchElementException.class);
    }
}
