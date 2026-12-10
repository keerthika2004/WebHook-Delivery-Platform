package dev.hooklane.api.service;

import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import dev.hooklane.api.repository.ApplicationRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ApplicationServiceTest {

    @Mock
    private ApplicationRepository repository;

    @Test
    void createsApplicationWithGeneratedApiKeyAndFindsById() {
        ApplicationService service = new ApplicationService(repository);
        when(repository.insert(any(), eq("Billing"), anyString(), anyString(), any()))
                .thenAnswer(inv -> new ApplicationRecord(
                        inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3), inv.getArgument(4)
                ));

        var created = service.create("Billing");
        assertThat(created.rawApiKey()).startsWith("hl_live_");
        assertThat(created.application().name()).isEqualTo("Billing");

        UUID id = created.application().id();
        when(repository.findById(id)).thenReturn(Optional.of(created.application()));
        assertThat(service.findById(id)).contains(created.application());

        assertThatThrownBy(() -> service.create("   ")).isInstanceOf(IllegalArgumentException.class);
    }
}
