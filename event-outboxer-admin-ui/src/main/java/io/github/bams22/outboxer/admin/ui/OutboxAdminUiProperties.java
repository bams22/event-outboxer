/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.admin.ui;

import java.util.Locale;
import lombok.Getter;
import lombok.Setter;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.Assert;

/**
 * Opt-in UI settings. Only an explicit subset of non-secret values is sent to the browser.
 */
@Getter
@Setter
@ConfigurationProperties("event-outboxer.admin.ui")
public class OutboxAdminUiProperties {

    /**
     * Publish the UI routes when the library is enabled.
     */
    private boolean enabled;

    /**
     * Servlet-relative mount point without a trailing slash.
     */
    private String basePath = "/outbox-ui";

    /**
     * Select exactly one authentication method.
     */
    private final Auth auth = new Auth();

    public enum Mode {
        BASIC,
        APPLICATION_TOKEN
    }

    @Getter
    @Setter
    public static class Auth {
        /**
         * Required when enabling the UI.
         */
        private @Nullable Mode mode;

        /**
         * The single administrator of the isolated Basic API.
         */
        private final Basic basic = new Basic();

        /**
         * How to pass the operator's token to the application.
         */
        private final Token token = new Token();
    }

    @Getter
    @Setter
    public static class Basic {
        /**
         * Basic user name without a colon.
         */
        private String username = "";

        /**
         * Password supplied externally, for example via a secret reference.
         */
        private String password = "";

        void validate() {
            Assert.isTrue(
                    usable(username) && !username.contains(":"),
                    "event-outboxer.admin.ui.auth.basic.username is required and cannot contain"
                            + " ':'");
            Assert.isTrue(
                    usable(password), "event-outboxer.admin.ui.auth.basic.password is required");
        }

        private static boolean usable(String value) {
            return !value.isBlank()
                    && !value.contains("${")
                    && value.chars().noneMatch(Character::isISOControl);
        }
    }

    @Getter
    @Setter
    public static class Token {
        /**
         * HTTP header read by the application's authentication filter.
         */
        private String headerName = "Authorization";

        /**
         * Scheme prepended with one separating space, or empty to send the raw token.
         */
        private String prefix = "Bearer";

        void validate() {
            String name = headerName.toLowerCase(Locale.ROOT);
            Assert.isTrue(
                    name.matches("[a-z0-9._-]+")
                            && !name.startsWith("sec-")
                            && !name.startsWith("proxy-")
                            && !name.startsWith("x-forwarded-")
                            && !isReserved(name),
                    "event-outboxer.admin.ui.auth.token.header-name must be a usable request"
                            + " header");
            Assert.isTrue(
                    prefix.matches("[A-Za-z0-9._~-]*"),
                    "event-outboxer.admin.ui.auth.token.prefix must be a scheme or empty");
        }

        private static boolean isReserved(String name) {
            return switch (name) {
                case "accept",
                        "accept-charset",
                        "accept-encoding",
                        "access-control-request-headers",
                        "access-control-request-method",
                        "connection",
                        "content-length",
                        "content-type",
                        "cookie",
                        "cookie2",
                        "date",
                        "dnt",
                        "expect",
                        "forwarded",
                        "host",
                        "keep-alive",
                        "origin",
                        "referer",
                        "set-cookie",
                        "te",
                        "trailer",
                        "transfer-encoding",
                        "upgrade",
                        "via" ->
                        true;
                default -> false;
            };
        }
    }

    void validate() {
        validatePath(basePath, "event-outboxer.admin.ui.base-path");
        Assert.notNull(
                auth.mode, "event-outboxer.admin.ui.auth.mode must be BASIC or APPLICATION_TOKEN");
        if (auth.mode == Mode.BASIC) {
            auth.basic.validate();
        } else {
            auth.token.validate();
        }
    }

    static void validatePath(String path, String property) {
        Assert.isTrue(
                path.matches("(/[A-Za-z0-9_-][A-Za-z0-9._~-]*)+"),
                property + " must be a local path without a trailing slash");
    }
}
