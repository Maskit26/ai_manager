class LLMProviderCallError(Exception):
    """The provider definitely rejected the call without accepting it."""


class LLMProviderTemporaryError(LLMProviderCallError):
    """A definitive rejection for which a bounded retry is safe."""

    retryable = True


class LLMProviderConfigurationError(LLMProviderCallError):
    """The connection must be corrected before this request can succeed."""

    retryable = False
    code = "provider_configuration_error"


class LLMProviderModelUnavailableError(LLMProviderConfigurationError):
    code = "model_unavailable"

    def __init__(self, model_id: str) -> None:
        self.model_id = model_id
        super().__init__(
            f"{self.code}: Model {model_id!r} is not available from the configured provider"
        )


class LLMProviderAmbiguousError(Exception):
    """The provider may have accepted or processed the call."""


class LLMProviderCircuitOpenError(LLMProviderCallError):
    """The provider circuit is open and no external call was made."""
