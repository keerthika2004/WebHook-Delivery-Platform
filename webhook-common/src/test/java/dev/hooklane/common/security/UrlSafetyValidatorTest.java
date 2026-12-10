package dev.hooklane.common.security;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.UnknownHostException;

import static org.assertj.core.api.Assertions.assertThat;

class UrlSafetyValidatorTest {

    @Test
    void allowsPublicHttpsAndHttpUrls() throws Exception {
        InetAddress publicIp = InetAddress.getByAddress("hooks.example.com", new byte[]{93, (byte) 184, (byte) 216, 34});
        UrlSafetyValidator validator = new UrlSafetyValidator(false, host -> new InetAddress[]{publicIp});

        assertThat(validator.validate("https://hooks.example.com/webhooks").valid()).isTrue();
        assertThat(validator.validate("http://hooks.example.com:8080/cb").valid()).isTrue();
    }

    @Test
    void blocksPrivateLoopbackMetadataAndInvalidSchemes() {
        UrlSafetyValidator validator = new UrlSafetyValidator(false, host -> switch (host) {
            case "metadata.test" -> new InetAddress[]{InetAddress.getByName("169.254.169.254")};
            case "rfc1918.test" -> new InetAddress[]{InetAddress.getByName("10.0.0.5")};
            case "cgnat.test" -> new InetAddress[]{InetAddress.getByName("100.64.0.1")};
            case "ipv6ula.test" -> new InetAddress[]{InetAddress.getByName("fd12:3456::1")};
            case "unresolvable.test" -> throw new UnknownHostException(host);
            default -> new InetAddress[]{InetAddress.getByName("127.0.0.1")};
        });

        assertThat(validator.validate("https://metadata.test/latest").valid()).isFalse();
        assertThat(validator.validate("https://rfc1918.test/hook").valid()).isFalse();
        assertThat(validator.validate("https://cgnat.test/hook").valid()).isFalse();
        assertThat(validator.validate("https://ipv6ula.test/hook").valid()).isFalse();
        assertThat(validator.validate("https://localhost/hook").valid()).isFalse();
        assertThat(validator.validate("https://metadata.google.internal/computeMetadata").valid()).isFalse();
        assertThat(validator.validate("ftp://hooks.example.com/file").valid()).isFalse();
        assertThat(validator.validate("https://user:pass@hooks.example.com/hook").valid()).isFalse();
        assertThat(validator.validate("https://unresolvable.test/hook").valid()).isFalse();
        assertThat(validator.validate("").valid()).isFalse();
        assertThat(validator.validate("not a url").valid()).isFalse();
    }

    @Test
    void allowsLocalhostWhenPrivateAddressesExplicitlyPermitted() {
        UrlSafetyValidator devValidator = new UrlSafetyValidator(true);
        assertThat(devValidator.validate("http://localhost:8089/webhook").valid()).isTrue();
        assertThat(devValidator.validate("ftp://localhost:8089/webhook").valid()).isFalse();
    }
}
