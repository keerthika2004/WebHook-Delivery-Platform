package dev.hooklane.common.security;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApiKeyHasherTest {

    @Test
    void generatesUniqueApiKeysSecretsAndVerifiesHashes() {
        String key1 = ApiKeyHasher.generateApiKey();
        String key2 = ApiKeyHasher.generateApiKey();
        String secret = ApiKeyHasher.generateSigningSecret();

        assertThat(key1).startsWith("hl_live_").isNotEqualTo(key2);
        assertThat(secret).startsWith("whsec_");

        String hash = ApiKeyHasher.sha256Hex(key1);
        assertThat(hash).hasSize(64);
        assertThat(ApiKeyHasher.matches(key1, hash)).isTrue();
        assertThat(ApiKeyHasher.matches(key2, hash)).isFalse();
        assertThat(ApiKeyHasher.matches(null, hash)).isFalse();
        assertThat(ApiKeyHasher.prefixOf(key1)).hasSize(14);
        assertThat(ApiKeyHasher.prefixOf("short")).isEqualTo("short");
        assertThat(ApiKeyHasher.prefixOf(null)).isEmpty();
    }

    @Test
    void rejectsBlankHashInput() {
        assertThatThrownBy(() -> ApiKeyHasher.sha256Hex(" "))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
