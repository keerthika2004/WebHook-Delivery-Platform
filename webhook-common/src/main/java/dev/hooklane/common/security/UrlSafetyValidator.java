package dev.hooklane.common.security;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Locale;

/**
 * SSRF-safe URL validator for webhook destination endpoints.
 *
 * <p>Validates scheme (http/https only) and resolves hostnames to verify they do not target
 * loopback, private RFC1918, link-local / cloud metadata (169.254.169.254), carrier-grade NAT,
 * multicast, or IPv6 unique-local addresses.
 */
public class UrlSafetyValidator {

    private final boolean allowPrivateAddresses;
    private final DnsResolver dnsResolver;

    @FunctionalInterface
    public interface DnsResolver {
        InetAddress[] resolveAll(String host) throws UnknownHostException;
    }

    public UrlSafetyValidator(boolean allowPrivateAddresses) {
        this(allowPrivateAddresses, InetAddress::getAllByName);
    }

    public UrlSafetyValidator(boolean allowPrivateAddresses, DnsResolver dnsResolver) {
        this.allowPrivateAddresses = allowPrivateAddresses;
        this.dnsResolver = dnsResolver;
    }

    public ValidationResult validate(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            return ValidationResult.invalid("Webhook URL must not be blank");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException ex) {
            return ValidationResult.invalid("Malformed webhook URL: " + ex.getMessage());
        }

        String scheme = uri.getScheme();
        if (scheme == null || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))) {
            return ValidationResult.invalid("Webhook URL scheme must be http or https");
        }

        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            return ValidationResult.invalid("Webhook URL must include a valid host");
        }

        if (uri.getUserInfo() != null) {
            return ValidationResult.invalid("Webhook URL must not embed credentials");
        }

        if (allowPrivateAddresses) {
            return ValidationResult.ok();
        }

        String normalizedHost = host.toLowerCase(Locale.ROOT);
        if (normalizedHost.equals("localhost")
                || normalizedHost.endsWith(".localhost")
                || normalizedHost.endsWith(".internal")
                || normalizedHost.equals("metadata.google.internal")) {
            return ValidationResult.invalid("Blocked private/internal host: " + host);
        }

        InetAddress[] addresses;
        try {
            addresses = dnsResolver.resolveAll(host);
        } catch (UnknownHostException ex) {
            return ValidationResult.invalid("Unable to resolve host: " + host);
        }

        if (addresses == null || addresses.length == 0) {
            return ValidationResult.invalid("Host resolved to no IP addresses: " + host);
        }

        for (InetAddress address : addresses) {
            if (isBlockedAddress(address)) {
                return ValidationResult.invalid("Blocked SSRF target IP address: " + address.getHostAddress());
            }
        }
        return ValidationResult.ok();
    }

    public static boolean isBlockedAddress(InetAddress address) {
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isLinkLocalAddress()
                || address.isSiteLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }

        if (address instanceof Inet4Address) {
            byte[] octets = address.getAddress();
            int first = octets[0] & 0xFF;
            int second = octets[1] & 0xFF;
            // 0.0.0.0/8 (this host), 100.64.0.0/10 (CGNAT), 169.254.0.0/16 (AWS/GCP metadata), 192.0.0.0/24, 198.18.0.0/15
            if (first == 0) {
                return true;
            }
            if (first == 100 && (second >= 64 && second <= 127)) {
                return true;
            }
            if (first == 169 && second == 254) {
                return true;
            }
            if (first == 198 && (second == 18 || second == 19)) {
                return true;
            }
        } else if (address instanceof Inet6Address) {
            byte[] bytes = address.getAddress();
            int first = bytes[0] & 0xFF;
            // Unique Local Address fc00::/7 (fc00..fdff)
            if ((first & 0xFE) == 0xFC) {
                return true;
            }
        }
        return false;
    }

    public record ValidationResult(boolean valid, String reason) {
        public static ValidationResult ok() {
            return new ValidationResult(true, null);
        }

        public static ValidationResult invalid(String reason) {
            return new ValidationResult(false, reason);
        }
    }
}
