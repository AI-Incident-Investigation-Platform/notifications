from enum import StrEnum


class Channel(StrEnum):
    INBOX = "inbox"
    EMAIL = "email"


class NotificationKind(StrEnum):
    INCIDENT_CREATED = "incident.created"
    INVESTIGATION_FINISHED = "investigation.finished"
    REVIEW_CREATED = "review.created"
    MEMBER_ADDED = "member.added"
    INTEGRATION_DEGRADED = "integration.degraded"
    EXPORT_READY = "export.ready"
    EXPORT_FAILED = "export.failed"
    INVITATION_RECEIVED = "invitation.received"


class WebhookEvent(StrEnum):
    INCIDENT_CREATED = "incident.created"
    INCIDENT_RESOLVED = "incident.resolved"
    INVESTIGATION_FINISHED = "investigation.finished"
    REVIEW_CREATED = "review.created"
