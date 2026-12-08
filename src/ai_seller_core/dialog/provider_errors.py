class LLMProviderCallError(Exception):
    """The provider definitely rejected the call without accepting it."""


class LLMProviderTemporaryError(LLMProviderCallError):
    """A definitive rejection for which a bounded retry is safe."""


class LLMProviderAmbiguousError(Exception):
    """The provider may have accepted or processed the call."""


class LLMProviderCircuitOpenError(LLMProviderCallError):
    """The provider circuit is open and no external call was made."""
