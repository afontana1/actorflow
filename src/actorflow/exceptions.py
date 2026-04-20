class ActorflowError(Exception):
    """Base exception for the package."""


class ActorNotFoundError(ActorflowError):
    """Raised when an actor reference is unknown to the registry."""


class MailboxEmptyError(ActorflowError):
    """Raised when a mailbox pop is attempted on an empty mailbox."""


class MailboxFullError(ActorflowError):
    """Raised when a bounded mailbox cannot accept another message."""


class InvalidTransitionError(ActorflowError):
    """Raised when an FSM transition is invalid."""


class ActorProcessingError(ActorflowError):
    """Raised when actor message handling fails."""

    def __init__(self, actor_id: str, envelope, cause: Exception) -> None:
        super().__init__(f"actor {actor_id!r} failed while handling {getattr(envelope, 'message_type', '<unknown>')!r}: {cause}")
        self.actor_id = actor_id
        self.envelope = envelope
        self.cause = cause


class TransportDuplicateError(ActorflowError):
    """Raised when a remote message is detected as a duplicate."""


class RemoteDeliveryError(ActorflowError):
    """Raised when a remote delivery cannot be completed after retries."""
