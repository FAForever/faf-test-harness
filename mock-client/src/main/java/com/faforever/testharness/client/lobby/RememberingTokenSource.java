package com.faforever.testharness.client.lobby;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * A {@link TokenSource} that remembers the last token it handed out.
 *
 * <p>The token the lobby authenticates with is also the one the real client hands faf-pioneer,
 * which exchanges it for a faf-icebreaker session. Wrapping the session's source in this one is how
 * the adapter launch gets it, without a second exchange.
 */
public final class RememberingTokenSource implements TokenSource {

    /** The source that produces the tokens. */
    private final TokenSource source;

    /** The last token produced; {@code null} until one was. */
    private volatile String last;

    /**
     * Wraps {@code source}.
     *
     * @param source the source that produces the tokens
     */
    public RememberingTokenSource(final TokenSource source) {
        this.source = Objects.requireNonNull(source, "source");
    }

    @Override
    public CompletableFuture<AccessToken> obtain() {
        return source.obtain()
                .thenApply(
                        token -> {
                            last = token.token();
                            return token;
                        });
    }

    /**
     * The last token handed out.
     *
     * @return the token, or empty before the first
     */
    public Optional<String> last() {
        return Optional.ofNullable(last);
    }
}
